use super::*;
use bytes::Bytes;
use std::sync::atomic::{AtomicUsize, Ordering};
use talon_core::ObjectStat;

#[derive(Default)]
struct Origin {
    fetches: AtomicUsize,
}
#[async_trait::async_trait]
impl BackendStore for Origin {
    async fn fetch_range_if_match(
        &self,
        object: &ObjectId,
        offset: u64,
        len: u64,
        if_match: Option<&Version>,
    ) -> talon_core::Result<Bytes> {
        if let Some(expected) = if_match {
            if expected.as_str() != "v1" {
                return Err(Error::VersionMismatch {
                    expected: expected.0.clone(),
                    found: "v1".into(),
                });
            }
        }
        self.fetch_range(object, offset, len).await
    }

    async fn fetch_range(&self, _: &ObjectId, offset: u64, len: u64) -> talon_core::Result<Bytes> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        Ok(Bytes::from(
            (offset..offset + len)
                .map(|i| (i % 251) as u8)
                .collect::<Vec<_>>(),
        ))
    }
    async fn head(&self, _: &ObjectId) -> talon_core::Result<ObjectStat> {
        Ok(ObjectStat {
            len: 1024,
            version: Version::new("v1"),
        })
    }
}
fn object() -> ObjectId {
    ObjectId::new(Backend::S3, "bucket", "object")
}
fn id() -> BlockId {
    BlockId::new(object(), 0, 256, Version::new("v1"))
}
fn request(offset: u64, len: u64) -> RangeRequest {
    RangeRequest {
        object: object(),
        offset,
        len,
    }
}
fn runtime(root: &Path, l1: bool, capacity: u64, tti: u64) -> WorkerRuntime {
    runtime_with_paged_store(root, l1, capacity)
        .with_page_gc(PageGcConfig {
            tti_ms: tti,
            checkpoint_interval_ms: 10,
            ..Default::default()
        })
        .unwrap()
}

fn runtime_with_paged_store(root: &Path, l1: bool, capacity: u64) -> WorkerRuntime {
    let paged = PagedBlockStore::open(root.join("paged"), 16).unwrap();
    runtime_with_open_paged_store(root, paged, l1, capacity)
}

fn runtime_with_open_paged_store(
    root: &Path,
    paged: PagedBlockStore,
    l1: bool,
    capacity: u64,
) -> WorkerRuntime {
    let capacity = capacity.div_ceil(16) * disk_unit();
    let index = Arc::new(BlockIndex::new());
    for entry in paged.scan_allocated().unwrap() {
        index.commit_stored(entry);
    }
    WorkerRuntime::new_with_l1(
        WholeBlockStore::open(root.join("whole")).unwrap(),
        Some(paged),
        index,
        Arc::new(InFlightLoads::new()),
        Arc::new(Origin::default()),
        256,
        capacity,
        if l1 { 256 } else { 0 },
        16,
        WorkerMetrics::new(capacity),
    )
}
async fn collect_all(r: &WorkerRuntime) -> u64 {
    let report = r.gc_once().await;
    assert!(report.completed_scan, "one invocation must finish the scan");
    report.bytes
}

#[tokio::test]
async fn gc_scans_all_pages_despite_batch_limits_and_restarts_from_the_beginning() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 100);
    r.page_gc_config.scan_batch_size = 1;
    r.page_gc_config.delete_batch_size = 1;
    r.page_clock.set(10000);
    // No data files are needed for a pass that only checks unexpired metadata.
    let count = 65_537;
    let mut wide = id();
    wide.block_size = count;
    let state = r.page_lifecycle.block(&wide);
    for page in 0..count {
        state.register_fixture(PageIndex(page), Some(10000), 10000, false);
    }
    for _ in 0..2 {
        let report = r.gc_once().await;
        assert!(report.completed_scan);
        assert_eq!(report.checked, count as usize);
        assert_eq!(report.reclaimed, 0);
    }
}

#[tokio::test]
async fn scheduled_page_scan_keeps_a_cursor_and_bounded_candidates() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    r.page_clock.set(10000);
    let mut wide = id();
    wide.block_size = 10_000;
    let state = r.page_lifecycle.block(&wide);
    for page in 0..10_000 {
        state.register_fixture(PageIndex(page), Some(10000), 10000, false);
    }
    let first = r.gc_next_batch().await;
    assert!(!first.completed_scan);
    assert!(first.checked <= 4096);
    let mut checked = first.checked;
    loop {
        let report = r.gc_next_batch().await;
        checked += report.checked;
        if report.completed_scan {
            break;
        }
    }
    assert_eq!(
        checked, 10000,
        "a continuation must resume, not rescan the prefix"
    );
    let (candidates, stats) =
        r.page_lifecycle
            .scan(&mut ScanCursor::default(), 4096, 20000, Some(100), 64);
    assert_eq!(candidates.len(), 64);
    assert!(!stats.completed);
}

#[tokio::test]
async fn disabled_tti_still_records_access_and_checkpoints() {
    for l1 in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let r = runtime(root.path(), l1, 0, 0);
        r.page_clock.set(10000);
        r.serve_range(&request(0, 32)).await.unwrap();
        let block = r.page_lifecycle.get(&id()).unwrap();
        assert_eq!(r.checkpoint_access_times().await.blocks, 1);
        r.page_clock.set(20000);
        assert_eq!(r.page_access_time(), Some(20000));
        assert_eq!(
            r.serve_range(&request(0, 16)).await.unwrap(),
            Bytes::from((0u8..16).collect::<Vec<_>>())
        );
        assert!(matches!(
            r.serve(&request(0, 32)).await.unwrap(),
            ServeOutcome::SendfileMany(_)
        ));
        assert_eq!(block.last_access(0), Some(20000));
        assert_eq!(r.checkpoint_access_times().await.blocks, 1);
        assert_eq!(r.gc_once().await.reclaimed, 0);
    }
}

#[tokio::test]
#[allow(clippy::await_holding_lock)] // Deliberately prove the clean path does not acquire this lock.
async fn clean_checkpoint_does_not_traverse_page_states() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 1000);
    r.serve_range(&request(0, 16)).await.unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    let block = r.page_lifecycle.block(&id());
    let rows = block.hold_rows();
    let held = rows.write().unwrap();
    let result =
        tokio::time::timeout(Duration::from_millis(500), r.checkpoint_access_times()).await;
    drop(held);
    let report = result.expect("a clean checkpoint must not lock resident page states");
    assert_eq!(report.blocks, 0);
    assert_eq!(report.bytes, 0);
}

fn checkpoint_block(shard: usize) -> BlockId {
    (0..)
        .map(|offset| BlockId {
            offset: offset * 4096,
            block_size: 4096,
            ..id()
        })
        .find(|block| crate::page_lifecycle::disk_shard(block) == shard)
        .unwrap()
}

async fn fill_access_log_to_compaction_threshold(r: &WorkerRuntime) -> std::path::PathBuf {
    use crate::page_access_shard::LOG_NAME;

    r.page_clock.set(10_000);
    r.serve_range(&request(0, 32)).await.unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    let block = id();
    let shard = crate::page_lifecycle::disk_shard(&block);
    let dir = r.paged.as_ref().unwrap().dir_for(&block);
    let shard_dir = dir.parent().unwrap();
    let log = shard_dir.join(LOG_NAME);
    let header_bytes = std::fs::metadata(&log).unwrap().len() as usize;
    r.page_clock.set(20_000);
    r.serve_range(&request(0, 16)).await.unwrap();
    assert_eq!(r.checkpoint_access_times().await.bytes, 35);
    let mut prefix = std::fs::read(&log).unwrap();
    let frame = &prefix[header_bytes..];
    // Use a valid on-disk prefix so shutdown and recovery both exercise it.
    prefix.extend_from_slice(&frame.repeat((1 << 20) / frame.len()));
    std::fs::write(log, &prefix).unwrap();
    let gate = r.page_lifecycle.checkpoint_gate(shard);
    let mut journal = gate.lock().await;
    journal.log_bytes = prefix.len() as u64;
    assert!(journal.compact());
    assert_eq!(r.page_lifecycle.checkpoint_backlog().pending_rebuilds, 0);
    shard_dir.to_owned()
}

#[tokio::test]
async fn stopping_optional_compaction_before_admission_leaves_shutdown_delta_eligible() {
    use crate::page_access_shard::{BEFORE_DIRECTORY_PROBE, FILE_NAME, LOG_NAME};

    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 100);
    r.fallback_background_io = Arc::new(tokio::sync::Semaphore::new(1));
    let shard_dir = fill_access_log_to_compaction_threshold(&r).await;
    let block = id();
    let shard = crate::page_lifecycle::disk_shard(&block);
    let gate = r.page_lifecycle.checkpoint_gate(shard);
    let original = *gate.lock().await;
    let baseline = std::fs::read(shard_dir.join(FILE_NAME)).unwrap();
    r.page_clock.set(30_000);
    r.serve_range(&request(0, 16)).await.unwrap();

    let (stop, stopped) = tokio::sync::watch::channel(false);
    for _ in 0..shard {
        r.checkpoint_periodic(&stopped).await;
    }
    let held = r.background_io_slots().try_acquire().unwrap();
    let (started, probe) = tokio::sync::oneshot::channel();
    BEFORE_DIRECTORY_PROBE.with(|hook| {
        hook.replace(Some(Box::new(move || started.send(()).unwrap())));
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(r.checkpoint_periodic(&stopped), async {
            // The writer takes the probe after capturing the full cut and
            // before waiting for the held slot.
            while BEFORE_DIRECTORY_PROBE.with(|hook| hook.borrow().is_some()) {
                tokio::task::yield_now().await;
            }
            stop.send_replace(true);
        });
    })
    .await
    .unwrap();
    assert!(probe.await.is_err());
    tokio::time::timeout(Duration::from_secs(2), r.drain_page_mutations())
        .await
        .unwrap();
    assert_eq!(r.page_lifecycle.checkpoint_backlog().pending_rebuilds, 0);
    drop(held);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    assert_eq!(r.checkpoint_pages_on_shutdown(deadline, 35).await, 35);
    assert_eq!(gate.lock().await.generation, original.generation);
    assert_eq!(
        std::fs::metadata(shard_dir.join(LOG_NAME)).unwrap().len(),
        original.log_bytes + 35
    );
    assert_eq!(std::fs::read(shard_dir.join(FILE_NAME)).unwrap(), baseline);
    drop(r);
    let reopened = runtime(root.path(), false, 0, 100);
    assert_eq!(
        reopened.page_lifecycle.block(&block).last_access(0),
        Some(30_000)
    );
}

#[tokio::test]
async fn stopping_optional_compaction_after_sampling_requires_full_retry() {
    use super::page_maintenance::BEFORE_ACCESS_SNAPSHOT_PUBLISH;
    use crate::page_access_shard::{FILE_NAME, LOG_NAME};

    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    let shard_dir = fill_access_log_to_compaction_threshold(&r).await;
    let block = id();
    let shard = crate::page_lifecycle::disk_shard(&block);
    let gate = r.page_lifecycle.checkpoint_gate(shard);
    let generation = gate.lock().await.generation;
    let baseline = std::fs::read(shard_dir.join(FILE_NAME)).unwrap();
    let log = std::fs::read(shard_dir.join(LOG_NAME)).unwrap();
    r.page_clock.set(30_000);
    r.serve_range(&request(0, 16)).await.unwrap();

    let (stop, stopped) = tokio::sync::watch::channel(false);
    for _ in 0..shard {
        r.checkpoint_periodic(&stopped).await;
    }
    let life = r.page_lifecycle.clone();
    BEFORE_ACCESS_SNAPSHOT_PUBLISH.with(|hook| {
        hook.replace(Some(Box::new(move || {
            assert_eq!(life.checkpoint_backlog().pending_rebuilds, 1);
            stop.send_replace(true);
        })));
    });
    r.checkpoint_periodic(&stopped).await;
    assert!(*stopped.borrow());

    // A subsequent touch must not authorize a delta after a partial full scan.
    r.page_clock.set(40_000);
    r.serve_range(&request(16, 16)).await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    assert_eq!(r.checkpoint_pages_on_shutdown(deadline, 1024).await, 0);
    assert_eq!(std::fs::read(shard_dir.join(FILE_NAME)).unwrap(), baseline);
    assert_eq!(std::fs::read(shard_dir.join(LOG_NAME)).unwrap(), log);
    let saved = r.checkpoint_access_times().await;
    assert_eq!((saved.blocks, saved.failures), (1, 0));
    assert_ne!(gate.lock().await.generation, generation);
    assert_eq!(r.page_lifecycle.checkpoint_backlog().pending_rebuilds, 0);
    drop(r);
    let state = runtime(root.path(), false, 0, 100)
        .page_lifecycle
        .block(&block);
    assert_eq!(
        (state.last_access(0), state.last_access(1)),
        (Some(30_000), Some(40_000))
    );
}

#[tokio::test]
async fn removal_before_first_full_dirty_clear_keeps_the_captured_cut_valid() {
    use super::page_maintenance::BEFORE_ACCESS_SAMPLE;
    use crate::page_access_shard;

    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    let shard_dir = fill_access_log_to_compaction_threshold(&r).await;
    let block = id();
    let shard = crate::page_lifecycle::disk_shard(&block);
    let gate = r.page_lifecycle.checkpoint_gate(shard);
    let generation = gate.lock().await.generation;
    r.page_clock.set(30_000);
    r.serve_range(&request(0, 16)).await.unwrap();

    let owner = r.clone();
    BEFORE_ACCESS_SAMPLE.with(|hook| {
        hook.replace(Some(Box::new(move || {
            assert_eq!(
                owner.page_lifecycle.checkpoint_backlog().pending_rebuilds,
                0
            );
            let page = PageIndex(1);
            owner
                .paged
                .as_ref()
                .unwrap()
                .evict_page(&id(), page)
                .unwrap();
            assert!(owner.index.clear_page(&id(), page));
        })));
    });
    let saved = r.checkpoint_access_times().await;
    assert_eq!((saved.blocks, saved.failures), (1, 0));
    assert_ne!(gate.lock().await.generation, generation);
    let pending = r.page_lifecycle.checkpoint_backlog();
    assert_eq!(
        (pending.pending_deletions, pending.pending_rebuilds),
        (1, 0)
    );
    let replay = page_access_shard::load(&shard_dir, shard, 16, 30_000).unwrap();
    assert_eq!(
        replay.records[&page_access_shard::standalone(&block)].records,
        [(0, 30_000)].into()
    );
}

#[tokio::test]
async fn periodic_stop_finishes_snapshot_publication_and_retirement() {
    use super::page_maintenance::{AFTER_ACCESS_SNAPSHOT_PUBLISH, BEFORE_ACCESS_SNAPSHOT_PUBLISH};
    use crate::page_access_shard::{BEFORE_DIRECTORY_SYNC, LOG_NAME};

    for stop_after_rename in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let r = runtime(root.path(), false, 0, 100);
        let block = id();
        let shard = crate::page_lifecycle::disk_shard(&block);
        r.page_clock.set(10_000);
        r.serve_range(&request(0, 16)).await.unwrap();
        assert_eq!(r.checkpoint_access_times().await.blocks, 1);
        let gate = r.page_lifecycle.checkpoint_gate(shard);
        let old_generation = gate.lock().await.generation;
        let dir = r.paged.as_ref().unwrap().dir_for(&block);
        let log = dir.parent().unwrap().join(LOG_NAME);
        r.page_lifecycle.begin_checkpoint_snapshot(shard);

        let (stop, stopped) = tokio::sync::watch::channel(false);
        for _ in 0..shard {
            r.checkpoint_periodic(&stopped).await;
        }
        let state = r.page_lifecycle.block(&block);
        BEFORE_ACCESS_SNAPSHOT_PUBLISH.with(|probe| {
            probe.replace(Some(Box::new(move || {
                state
                    .acquire(PageIndex(0))
                    .unwrap()
                    .record_access_and_release(Some(20_000));
            })));
        });
        let stop = Box::new(move || {
            stop.send(true).unwrap();
        });
        if stop_after_rename {
            BEFORE_DIRECTORY_SYNC.with(|probe| probe.replace(Some(stop)));
        } else {
            AFTER_ACCESS_SNAPSHOT_PUBLISH.with(|probe| probe.replace(Some(stop)));
        }
        let bytes = r.page_gc_metrics.checkpoint_bytes.get();
        r.checkpoint_periodic(&stopped).await;
        assert!(*stopped.borrow());
        let published = *gate.lock().await;
        assert_ne!(published.generation, old_generation);
        assert_eq!(published.log_bytes, 20);
        assert_eq!(std::fs::metadata(&log).unwrap().len(), published.log_bytes);
        assert_eq!(
            r.page_gc_metrics.checkpoint_bytes.get() - bytes,
            published.snapshot_bytes + 20
        );
        assert_eq!(r.page_lifecycle.checkpoint_backlog().pending_rebuilds, 0);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        assert_eq!(r.checkpoint_pages_on_shutdown(deadline, 35).await, 35);
        drop(r);
        let reopened = runtime(root.path(), false, 0, 100);
        assert_eq!(
            reopened.page_lifecycle.block(&block).last_access(0),
            Some(20_000)
        );
    }
}

#[tokio::test]
async fn periodic_stop_retires_synced_tombstone_and_age_frames() {
    use super::page_maintenance::{AFTER_ACCESS_FRAME_SYNC, AFTER_ACCESS_TOMBSTONE_SYNC};
    use crate::page_access_shard::LOG_NAME;

    for stop_after_tombstone in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let r = runtime(root.path(), false, 0, 100);
        let block = id();
        let shard = crate::page_lifecycle::disk_shard(&block);
        r.page_clock.set(10_000);
        r.serve_range(&request(0, 32)).await.unwrap();
        assert_eq!(r.checkpoint_access_times().await.blocks, 1);
        let paged = r.paged.as_ref().unwrap();
        let log = paged.dir_for(&block).parent().unwrap().join(LOG_NAME);
        let initial_len = std::fs::metadata(&log).unwrap().len();
        paged.evict_page(&block, PageIndex(1)).unwrap();
        assert!(r.index.clear_page(&block, PageIndex(1)));
        r.page_lifecycle
            .block(&block)
            .acquire(PageIndex(0))
            .unwrap()
            .record_access_and_release(Some(20_000));
        let (stop, stopped) = tokio::sync::watch::channel(false);
        for _ in 0..shard {
            r.checkpoint_periodic(&stopped).await;
        }
        let hook = if stop_after_tombstone {
            &AFTER_ACCESS_TOMBSTONE_SYNC
        } else {
            &AFTER_ACCESS_FRAME_SYNC
        };
        hook.with(|probe| probe.replace(Some(Box::new(move || stop.send(true).unwrap()))));
        r.checkpoint_periodic(&stopped).await;
        assert!(*stopped.borrow());
        assert_eq!(r.page_lifecycle.checkpoint_backlog().pending_deletions, 0);
        assert_eq!(
            std::fs::metadata(&log).unwrap().len() - initial_len,
            if stop_after_tombstone { 27 } else { 62 }
        );

        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        assert_eq!(
            r.checkpoint_pages_on_shutdown(deadline, 35).await,
            if stop_after_tombstone { 35 } else { 0 }
        );
        assert_eq!(std::fs::metadata(&log).unwrap().len() - initial_len, 62);
        drop(r);
        let reopened = runtime(root.path(), false, 0, 100);
        let pages = reopened.page_lifecycle.block(&block);
        assert_eq!(
            (pages.last_access(0), pages.last_access(1)),
            (Some(20_000), None)
        );
    }
}

#[test]
fn periodic_stop_does_not_join_delta_acknowledgement_without_frame_io() {
    use super::page_maintenance::AFTER_ACCESS_DELTA_SAMPLE;
    use crate::page_access_shard::LOG_NAME;
    use std::sync::mpsc;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    rt.block_on(async {
        for dirty_summary in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let r = runtime(root.path(), false, 0, 100);
            let block = id();
            let state = r.page_lifecycle.block(&block);
            r.page_clock.set(10_000);
            r.serve_range(&request(0, 32)).await.unwrap();
            assert_eq!(r.checkpoint_access_times().await.blocks, 1);
            let paged = r.paged.as_ref().unwrap();
            let log = paged.dir_for(&block).parent().unwrap().join(LOG_NAME);
            let initial = std::fs::metadata(&log).unwrap().len();
            if dirty_summary {
                state
                    .acquire(PageIndex(1))
                    .unwrap()
                    .record_access_and_release(Some(20_000));
            }
            paged.evict_page(&block, PageIndex(1)).unwrap();
            assert!(r.index.clear_page(&block, PageIndex(1)));
            assert_eq!(state.dirty().is_some(), dirty_summary);

            let (stop, stopped) = tokio::sync::watch::channel(false);
            for _ in 0..crate::page_lifecycle::disk_shard(&block) {
                r.checkpoint_periodic(&stopped).await;
            }
            let (release, held) = mpsc::channel::<()>();
            let (sampled, at_ack) = tokio::sync::oneshot::channel();
            AFTER_ACCESS_DELTA_SAMPLE.with(|probe| {
                probe.replace(Some(Box::new(move || {
                    let (ready, started) = mpsc::channel();
                    tokio::task::spawn_blocking(move || {
                        ready.send(()).unwrap();
                        let _ = held.recv();
                    });
                    started.recv_timeout(Duration::from_secs(2)).unwrap();
                    sampled.send(()).unwrap();
                })));
            });
            let result = tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(r.checkpoint_periodic(&stopped), async {
                    at_ack.await.unwrap();
                    stop.send(true).unwrap();
                });
            })
            .await;
            let cursor_released = r.page_checkpoint.try_lock().is_ok();
            drop(release);
            result.expect("a frame without I/O must release the checkpoint during stop");
            assert!(cursor_released);
            assert_eq!(r.page_lifecycle.checkpoint_backlog().pending_deletions, 0);
            assert_eq!(std::fs::metadata(&log).unwrap().len(), initial + 27);
            assert_eq!(state.dirty().is_some(), dirty_summary);
            assert_eq!(r.checkpoint_access_times().await.bytes, 0);
            assert!(state.dirty().is_none());
        }
    });
}

#[tokio::test]
async fn matching_log_failure_keeps_the_durable_snapshot_and_schedules_repair() {
    use super::page_maintenance::BEFORE_ACCESS_SNAPSHOT_PUBLISH;
    use crate::page_access_shard::{self, FILE_NAME, LOG_NAME};
    use crate::page_access_store::FAIL_CHECKPOINT;

    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    let block = id();
    let shard = crate::page_lifecycle::disk_shard(&block);
    let shard_dir = fill_access_log_to_compaction_threshold(&r).await;
    let log = shard_dir.join(LOG_NAME);
    let old_log = std::fs::read(&log).unwrap();
    let old_generation = r
        .page_lifecycle
        .checkpoint_gate(shard)
        .lock()
        .await
        .generation;

    // An ordinary removal schedules compaction without dirtying any page.
    r.page_clock.set(30_000);
    r.paged
        .as_ref()
        .unwrap()
        .evict_page(&block, PageIndex(1))
        .unwrap();
    assert!(r.index.clear_page(&block, PageIndex(1)));
    let life = r.page_lifecycle.clone();
    BEFORE_ACCESS_SNAPSHOT_PUBLISH.with(|hook| {
        hook.replace(Some(Box::new(move || {
            let backlog = life.checkpoint_backlog();
            assert_eq!(
                (
                    backlog.dirty_blocks,
                    backlog.pending_deletions,
                    backlog.pending_rebuilds
                ),
                (0, 1, 0)
            );
        })));
    });
    FAIL_CHECKPOINT.with(|fault| fault.set(Some("after_log_rename")));
    let failed = r.checkpoint_access_times().await;
    FAIL_CHECKPOINT.with(|fault| fault.set(None));
    assert_eq!((failed.blocks, failed.failures), (0, 1));
    assert_eq!(
        failed.bytes,
        std::fs::metadata(shard_dir.join(FILE_NAME)).unwrap().len()
    );
    assert_eq!(r.page_gc_metrics.checkpoint_at.get(), 30.0);
    assert_eq!(r.page_gc_metrics.pending_rebuilds.get(), 1.0);
    assert_eq!(
        r.page_lifecycle
            .checkpoint_gate(shard)
            .lock()
            .await
            .generation,
        old_generation
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    assert_eq!(r.checkpoint_pages_on_shutdown(deadline, 1024).await, 0);

    // Without a synced matching-log rename, the old log may survive.
    std::fs::write(&log, old_log).unwrap();
    let replay = page_access_shard::load(&shard_dir, shard, 16, 30_000).unwrap();
    assert_eq!(replay.journal.log_bytes, 0);
    assert_ne!(replay.journal.generation, old_generation);
    assert_eq!(
        replay.records[&page_access_shard::standalone(&block)].records,
        [(0, 20_000)].into()
    );
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    assert_eq!(r.page_gc_metrics.pending_rebuilds.get(), 0.0);
    assert_eq!(
        page_access_shard::load(&shard_dir, shard, 16, 30_000)
            .unwrap()
            .journal
            .log_bytes,
        20
    );
}

#[tokio::test]
async fn append_header_only_failure_counts_bytes_without_refreshing_the_timestamp() {
    use crate::page_access_shard::LOG_NAME;
    use crate::page_access_store::FAIL_CHECKPOINT;

    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    r.page_clock.set(10_000);
    r.serve_range(&request(0, 16)).await.unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    r.page_clock.set(20_000);
    r.serve_range(&request(0, 16)).await.unwrap();
    let block = id();
    let shard = crate::page_lifecycle::disk_shard(&block);
    let gate = r.page_lifecycle.checkpoint_gate(shard);
    let log = r
        .paged
        .as_ref()
        .unwrap()
        .dir_for(&block)
        .parent()
        .unwrap()
        .join(LOG_NAME);
    std::fs::remove_file(&log).unwrap();
    gate.lock().await.log_bytes = 0;
    let previous_bytes = r.page_gc_metrics.checkpoint_bytes.get();
    FAIL_CHECKPOINT.with(|fault| fault.set(Some("file_sync")));
    let failed = r.checkpoint_access_times().await;
    FAIL_CHECKPOINT.with(|fault| fault.set(None));
    assert_eq!((failed.bytes, failed.blocks, failed.failures), (20, 0, 1));
    assert_eq!(std::fs::metadata(&log).unwrap().len(), 20);
    assert_eq!(
        r.page_gc_metrics.checkpoint_bytes.get(),
        previous_bytes + 20
    );
    assert_eq!(r.page_gc_metrics.checkpoint_at.get(), 10.0);
    assert_eq!(r.page_gc_metrics.pending_rebuilds.get(), 0.0);

    assert_eq!(r.checkpoint_access_times().await.bytes, 35);
    assert_eq!(r.page_gc_metrics.checkpoint_at.get(), 20.0);
}

#[tokio::test]
async fn append_open_length_and_rollback_failures_report_rebuilds_on_the_failed_tick() {
    use crate::page_access_shard::LOG_NAME;
    use crate::page_access_store::FAIL_CHECKPOINT;

    for stage in ["open", "length", "append_rollback"] {
        let root = tempfile::tempdir().unwrap();
        let r = runtime(root.path(), false, 0, 100);
        let block = id();
        let shard = crate::page_lifecycle::disk_shard(&block);
        let other_shard = (shard + 1) % crate::page_lifecycle::SHARDS;
        let other = checkpoint_block(other_shard);
        r.page_clock.set(10_000);
        r.serve_range(&request(0, 16)).await.unwrap();
        r.commit_fetched_page(&other, PageIndex(0), 4096, Bytes::from_static(&[8; 16]))
            .await
            .unwrap();
        assert_eq!(r.checkpoint_access_times().await.blocks, 2);
        r.page_clock.set(20_000);
        r.serve_range(&request(0, 16)).await.unwrap();
        let log = r
            .paged
            .as_ref()
            .unwrap()
            .dir_for(&block)
            .parent()
            .unwrap()
            .join(LOG_NAME);
        match stage {
            "open" => std::fs::remove_file(&log).unwrap(),
            "length" => std::fs::OpenOptions::new()
                .append(true)
                .open(&log)
                .unwrap()
                .set_len(21)
                .unwrap(),
            _ => FAIL_CHECKPOINT.with(|fault| fault.set(Some(stage))),
        }
        for _ in 0..shard {
            assert_eq!(r.checkpoint_next_shard().await.failures, 0);
        }
        let pages = r.page_lifecycle.block(&other);
        r.index.remove(&other).unwrap();
        pages.register_fixture(PageIndex(0), Some(12_000), 12_000, true);
        // Cleanup holds this gate across its filesystem operation.
        let cleanup = r
            .page_lifecycle
            .checkpoint_gate(other_shard)
            .lock_owned()
            .await;
        let failed = r.checkpoint_next_shard().await;
        FAIL_CHECKPOINT.with(|fault| fault.set(None));
        assert_eq!(
            (failed.bytes, failed.blocks, failed.failures),
            (0, 0, 1),
            "{stage}"
        );
        assert_eq!(r.page_gc_metrics.dirty_blocks.get(), 2.0, "{stage}");
        assert_eq!(r.page_gc_metrics.pending_deletions.get(), 1.0, "{stage}");
        assert_eq!(r.page_gc_metrics.pending_rebuilds.get(), 1.0, "{stage}");
        assert_eq!(r.page_gc_metrics.dirty_age.get(), 8.0, "{stage}");
        assert_eq!(r.page_gc_metrics.checkpoint_at.get(), 10.0, "{stage}");
        drop(cleanup);
        assert_eq!(r.checkpoint_access_times().await.blocks, 2, "{stage}");
        assert_eq!(r.page_gc_metrics.pending_rebuilds.get(), 0.0, "{stage}");
    }
}

#[tokio::test]
async fn shutdown_rollback_failure_records_rebuild_while_lifecycle_is_locked() {
    use super::page_maintenance::AFTER_ACCESS_DELTA_SAMPLE;
    use crate::page_access_shard::{Flush, Preparation};
    use crate::page_access_store::FAIL_CHECKPOINT;
    use std::sync::mpsc;

    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    let block = checkpoint_block(0);
    r.page_clock.set(10_000);
    r.commit_fetched_page(&block, PageIndex(0), 4096, Bytes::from_static(&[8; 16]))
        .await
        .unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    r.page_lifecycle
        .block(&block)
        .register_fixture(PageIndex(0), Some(20_000), 20_000, true);

    let life = r.page_lifecycle.clone();
    let (begin, sample_ready) = mpsc::channel();
    let (locked, held) = mpsc::channel();
    let (release, finish) = mpsc::channel();
    let holder = std::thread::spawn(move || {
        sample_ready.recv_timeout(Duration::from_secs(5)).unwrap();
        life.with_checkpoint_state_locked(0, || {
            locked.send(()).unwrap();
            finish.recv_timeout(Duration::from_secs(5)).unwrap();
        });
    });
    AFTER_ACCESS_DELTA_SAMPLE.with(|probe| {
        probe.replace(Some(Box::new(move || {
            begin.send(()).unwrap();
            held.recv_timeout(Duration::from_secs(2)).unwrap();
        })));
    });
    let flush = Flush::shutdown(tokio::time::Instant::now() + Duration::from_secs(2), 35);
    FAIL_CHECKPOINT.with(|fault| fault.set(Some("append_rollback")));
    let failed = r.flush_shutdown_access(&flush).await;
    FAIL_CHECKPOINT.with(|fault| fault.set(None));
    release.send(()).unwrap();
    holder.join().unwrap();
    assert_eq!(
        (failed.bytes, failed.failures, flush.byte_limit()),
        (0, 1, 0)
    );
    assert_eq!(r.page_gc_metrics.checkpoint_at.get(), 10.0);
    assert_eq!(r.page_gc_metrics.dirty_blocks.get(), 0.0);
    assert_eq!(r.page_gc_metrics.pending_rebuilds.get(), 0.0);

    let backlog = r.page_lifecycle.checkpoint_backlog();
    assert_eq!((backlog.dirty_blocks, backlog.pending_rebuilds), (1, 1));
    assert!(backlog.oldest_structural.is_some());
    assert!(
        r.page_lifecycle
            .checkpoint_cut(0, Preparation::Try)
            .unwrap()
            .snapshot_required
    );
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    assert_eq!(r.page_lifecycle.checkpoint_backlog().pending_rebuilds, 0);
}

#[tokio::test]
async fn checkpoint_membership_scheduled_full_ticks_share_sparse_inventory() {
    use crate::catalog::{Operation, StoreKind};

    const HISTORICAL_SLOTS: u64 = 8192;
    let root = tempfile::tempdir().unwrap();
    let directory = Arc::new(std::sync::RwLock::new(crate::index::Directory::default()));
    directory.write().unwrap().attach(16);
    let r = WorkerRuntime::new_with_l1(
        WholeBlockStore::open(root.path().join("whole")).unwrap(),
        Some(PagedBlockStore::open(root.path().join("paged"), 16).unwrap()),
        Arc::new(BlockIndex::from_catalog(directory.clone())),
        Arc::new(InFlightLoads::new()),
        Arc::new(Origin::default()),
        4096,
        0,
        0,
        16,
        WorkerMetrics::new(0),
    )
    .with_page_gc(PageGcConfig::default())
    .unwrap();
    r.page_clock.set(20_000);
    let early = checkpoint_block(0);
    let later = checkpoint_block(1);
    let admit = |block, now| {
        directory.write().unwrap().apply(
            block,
            StoreKind::Paged,
            &Operation::Put { page: 0, len: 4096 },
            None,
            Some(512),
        );
        r.page_lifecycle
            .block(block)
            .register(PageIndex(0), Some(now), now, true);
        std::fs::create_dir_all(r.paged.as_ref().unwrap().dir_for(block).parent().unwrap())
            .unwrap();
    };
    admit(&early, 10_000);
    let filler = |offset| BlockId { offset, ..id() };
    {
        let mut rows = directory.write().unwrap();
        for offset in 0..HISTORICAL_SLOTS {
            rows.apply(
                &filler(offset),
                StoreKind::Whole,
                &Operation::PutWhole { len: 1 },
                None,
                Some(512),
            );
        }
        for offset in 0..HISTORICAL_SLOTS - 64 {
            rows.apply(
                &filler(offset),
                StoreKind::Whole,
                &Operation::DeleteBlock,
                None,
                None,
            );
        }
    }
    let ceiling = r.index.policy_scan_ceiling();
    assert_eq!(ceiling, HISTORICAL_SLOTS as usize + 1);
    let first = r.checkpoint_next_shard().await;
    let first_work = r.page_lifecycle.checkpoint_inventory_work();

    // The preceding tick could not inventory this new paged member in a
    // reused hole. Its first full scheduled checkpoint must still include it.
    admit(&later, 20_000);
    assert_eq!(r.index.policy_scan_ceiling(), ceiling);
    let second = r.checkpoint_next_shard().await;
    let second_work = r.page_lifecycle.checkpoint_inventory_work();
    eprintln!("scheduled directory visits/locks first={first_work:?} cumulative={second_work:?}");
    for report in [first, second] {
        assert_eq!(report.failures, 0);
        assert_eq!(report.blocks, 1);
        assert!(report.bytes > 0);
    }
    assert_eq!(first_work, (65, 2));
    assert_eq!(second_work, first_work);
    let dir = r.paged.as_ref().unwrap().dir_for(&later);
    let shard = crate::page_access_shard::load(dir.parent().unwrap(), 1, 16, 20_000).unwrap();
    assert_eq!(
        shard.records[&crate::page_access_shard::standalone(&later)].records,
        [(0, 20_000)].into()
    );
}

#[tokio::test]
async fn scheduled_checkpoint_keeps_inventory_across_shard_failures() {
    use crate::page_access_store::CacheRootLock;
    use talon_core::WorkerConfig;

    let root = tempfile::tempdir().unwrap();
    let config = WorkerConfig {
        small_object_threshold_bytes: 0,
        block_size: 4096,
        l2_page_size_bytes: 4096,
        backend: Some("s3".into()),
        page_tti_hours: 0,
        background_io_concurrency: 1,
        ..Default::default()
    };
    let open = || {
        Worker::open_namespaces(
            &config,
            Arc::new(CacheRootLock::acquire(root.path()).unwrap()),
            Arc::new(Origin::default()),
            WorkerMetrics::new(config.capacity_bytes),
        )
        .unwrap()
    };
    let worker = open();
    let paged = worker.paged.as_ref().unwrap();
    let slots = worker.background_io_slots().clone();
    let probes = Arc::new(AtomicUsize::new(0));
    let count = probes.clone();
    worker.page_lifecycle.set_inventory_probe(move || {
        let _permit = slots
            .try_acquire()
            .expect("inventory must leave the shared I/O slot available");
        count.fetch_add(1, Ordering::Relaxed);
    });
    let blocks = [
        checkpoint_block(0),
        checkpoint_block(1),
        checkpoint_block(2),
    ];
    let ages = [10_000, 20_000, 30_000];
    let payload = Bytes::from(vec![0x5a; 4096]);
    for (block, age) in blocks.iter().zip(ages) {
        worker.page_clock.set(age);
        worker
            .commit_fetched_page(block, PageIndex(0), 4096, payload.clone())
            .await
            .unwrap();
    }
    let blocked_paths = [&blocks[0], &blocks[1]].map(|block| {
        let dir = paged.dir_for(block);
        let path = dir
            .parent()
            .unwrap()
            .join(crate::page_access_shard::FILE_NAME);
        std::fs::create_dir(&path).unwrap();
        path
    });
    for block in &blocks[..2] {
        let failed = worker.checkpoint_next_shard().await;
        assert_eq!((failed.blocks, failed.failures), (0, 1));
        assert!(
            worker
                .page_lifecycle
                .checkpoint_cut(
                    crate::page_lifecycle::disk_shard(block),
                    crate::page_access_shard::Preparation::Wait
                )
                .unwrap()
                .snapshot_required
        );
    }
    let success = worker.checkpoint_next_shard().await;
    assert_eq!((success.blocks, success.failures), (1, 0));
    assert_eq!(worker.page_lifecycle.checkpoint_inventory_work(), (3, 1));
    assert_eq!(probes.load(Ordering::Relaxed), 1);

    for path in blocked_paths {
        std::fs::remove_dir(path).unwrap();
    }
    let retry = worker.checkpoint_access_times().await;
    assert_eq!((retry.blocks, retry.failures), (2, 0));
    worker.drain_page_mutations().await;
    drop(worker);

    let reopened = open();
    for (block, age) in blocks.iter().zip(ages) {
        assert_eq!(
            reopened.page_lifecycle.get(block).unwrap().last_access(0),
            Some(age)
        );
        assert_eq!(
            reopened
                .cached_page(block, PageIndex(0), 4096)
                .await
                .unwrap(),
            Some(payload.clone()),
        );
    }
}

#[tokio::test]
async fn checkpoint_membership_explicit_flush_includes_admission_before_later_gate() {
    use crate::page_access_store::CacheRootLock;
    use talon_core::WorkerConfig;

    let root = tempfile::tempdir().unwrap();
    let config = WorkerConfig {
        small_object_threshold_bytes: 0,
        block_size: 4096,
        l2_page_size_bytes: 4096,
        backend: Some("s3".into()),
        page_tti_hours: 0,
        ..Default::default()
    };
    let open = || {
        Worker::open_namespaces(
            &config,
            Arc::new(CacheRootLock::acquire(root.path()).unwrap()),
            Arc::new(Origin::default()),
            WorkerMetrics::new(config.capacity_bytes),
        )
        .unwrap()
    };
    let r = open();
    assert!(r.index.uses_catalog());
    let early = checkpoint_block(0);
    let later = checkpoint_block(1);
    let body = Bytes::from(vec![0x5a; 4096]);
    r.page_clock.set(10_000);
    r.commit_fetched_page(&early, PageIndex(0), 4096, body.clone())
        .await
        .unwrap();
    let ceiling = r.index.policy_scan_ceiling();
    let gate = r.page_lifecycle.checkpoint_gate(1);
    let held = gate.lock().await;
    let worker = r.clone();
    let flush = tokio::spawn(async move { worker.checkpoint_access_times().await });
    tokio::time::timeout(Duration::from_secs(10), async {
        while r.page_lifecycle.checkpoint_start(0).2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    r.page_clock.set(20_000);
    r.commit_fetched_page(&later, PageIndex(0), 4096, body.clone())
        .await
        .unwrap();
    assert_eq!(r.index.policy_scan_ceiling(), ceiling + 1);
    drop(held);
    let report = flush.await.unwrap();
    assert_eq!(report.failures, 0);
    r.drain_page_mutations().await;
    drop(r);

    // Reopen without another flush. The later page's exact age must come
    // from this flush, and the catalog must still locate its payload.
    let restarted = open();
    let block = restarted.page_lifecycle.get(&later).unwrap();
    assert_eq!(block.last_access(0), Some(20_000));
    assert_eq!(report.blocks, 2);
    assert_eq!(
        restarted
            .cached_page(&later, PageIndex(0), 4096)
            .await
            .unwrap(),
        Some(body),
    );
}

#[tokio::test]
async fn access_only_checkpoint_failure_retries_without_structural_changes() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 1000);
    r.page_clock.set(10000);
    r.serve_range(&request(0, 16)).await.unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    let block = r.page_lifecycle.get(&id()).unwrap();
    r.page_clock.set(10100);
    r.serve_range(&request(0, 1)).await.unwrap();
    assert_eq!(block.dirty(), Some(10100));
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    let path = dir
        .parent()
        .unwrap()
        .join(crate::page_access_shard::LOG_NAME);
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    assert_eq!(r.checkpoint_access_times().await.failures, 1);
    assert_eq!(block.dirty(), Some(10100));
    std::fs::remove_dir(&path).unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    assert_eq!(block.dirty(), None);
    let recovered = crate::page_access_shard::load(
        dir.parent().unwrap(),
        crate::page_lifecycle::disk_shard(&id()),
        16,
        10100,
    )
    .unwrap();
    assert_eq!(
        recovered.records[&crate::page_access_shard::standalone(&id())].records[&0],
        10100
    );
    // Coalescing a durable timestamp must not schedule another shard rewrite.
    r.serve_range(&request(0, 1)).await.unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 0);
}

#[tokio::test]
async fn tti_strict_boundary_and_l1_l2_access_refresh_only_touched_page() {
    for l1 in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let r = runtime(root.path(), l1, 0, 100);
        r.page_clock.set(10000);
        r.serve_range(&request(0, 32)).await.unwrap();
        r.page_clock.set(10100);
        assert_eq!(collect_all(&r).await, 0);
        r.serve_range(&request(16, 1)).await.unwrap();
        r.page_clock.set(10101);
        assert_eq!(collect_all(&r).await, 16);
        assert!(!r.paged.as_ref().unwrap().has_page(&id(), PageIndex(0)));
        assert!(r.paged.as_ref().unwrap().has_page(&id(), PageIndex(1)));
        assert_eq!(r.lru.total_bytes(), disk_unit());
        assert_eq!(r.logical_resident_bytes(), 16);
        assert!(!r.l1.contains_page(&id(), PageIndex(0)));
    }
}

#[tokio::test]
async fn sendfile_refresh_and_open_handle_survives_gc() {
    use std::os::unix::fs::FileExt;
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    r.page_clock.set(10000);
    r.serve_range(&request(0, 32)).await.unwrap();
    r.page_clock.set(10099);
    let ServeOutcome::SendfileMany(handles) = r.serve(&request(0, 32)).await.unwrap() else {
        panic!("expected paged sendfile");
    };
    r.page_clock.set(10101);
    assert_eq!(collect_all(&r).await, 0);
    r.page_clock.set(10200);
    assert_eq!(collect_all(&r).await, 32);
    for (i, handle) in handles.iter().enumerate() {
        let f = std::fs::File::from(handle.fd.as_ref().try_clone().unwrap());
        let mut bytes = [0u8; 16];
        f.read_exact_at(&mut bytes, handle.offset).unwrap();
        assert_eq!(
            bytes.as_slice(),
            &(i as u8 * 16..i as u8 * 16 + 16).collect::<Vec<_>>()
        );
    }
    assert_eq!(r.logical_resident_bytes(), 0);
}

#[tokio::test]
async fn restart_and_failback_never_renew_missing_or_old_access() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    r.page_clock.set(10000);
    r.serve_range(&request(0, 32)).await.unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    // This access is intentionally lost on restart.
    r.page_clock.set(20000);
    r.serve_range(&request(0, 1)).await.unwrap();
    drop(r);
    for _ in 0..3 {
        let r = runtime(root.path(), false, 0, 100);
        let state = r.page_lifecycle.get(&id()).unwrap();
        assert_eq!(state.last_access(0), Some(10000));
    }
    let r = runtime(root.path(), false, 0, 100);
    assert_eq!(collect_all(&r).await, 32);
    assert_eq!(
        r.serve_range(&request(0, 1)).await.unwrap(),
        Bytes::from_static(&[0])
    );
    // A second worker on a different disk starts cold and can fetch independently.
    let other = tempfile::tempdir().unwrap();
    let failover = runtime(other.path(), false, 0, 100);
    assert_eq!(failover.logical_resident_bytes(), 0);
    failover.serve_range(&request(0, 1)).await.unwrap();
    assert_eq!(failover.logical_resident_bytes(), 16);
}

#[tokio::test]
async fn no_checkpoint_corrupt_checkpoint_and_disabled_tti() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 0);
    r.serve_range(&request(0, 16)).await.unwrap();
    assert_eq!(r.gc_once().await.reclaimed, 0);
    drop(r);
    let r = runtime(root.path(), false, 0, 100);
    assert_eq!(collect_all(&r).await, 16);
    r.serve_range(&request(0, 16)).await.unwrap();
    r.checkpoint_access_times().await;
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    drop(r);
    std::fs::write(dir.parent().unwrap().join("access.shard"), b"torn").unwrap();
    let r = runtime(root.path(), false, 0, 100);
    assert_eq!(collect_all(&r).await, 16);
}

#[tokio::test]
async fn unknown_page_can_be_accessed_before_claim_and_cache_only_never_fetches() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 0);
    r.serve_range(&request(0, 16)).await.unwrap();
    drop(r);
    let r = runtime(root.path(), false, 0, 100);
    let cached = CachedRangeRequest {
        object: object(),
        version: Version::new("v1"),
        offset: 0,
        len: 1,
    };
    r.serve_cached(&cached).await.unwrap();
    assert_eq!(collect_all(&r).await, 0);
    let now = r.page_clock.now();
    r.page_clock.set(now + 101);
    collect_all(&r).await;
    assert!(r
        .serve_cached(&cached)
        .await
        .unwrap_err()
        .downcast_ref::<CacheMiss>()
        .is_some());
}

#[tokio::test]
async fn unlink_failure_keeps_accounting_and_later_touch_cancels_retry() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), true, 0, 100);
    r.page_clock.set(10000);
    r.serve_range(&request(0, 16)).await.unwrap();
    let path = r.paged.as_ref().unwrap().dir_for(&id()).join("0.page");
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    r.page_clock.set(10101);
    assert_eq!(collect_all(&r).await, 0);
    assert_eq!(r.logical_resident_bytes(), 16);
    assert_eq!(r.lru.total_bytes(), disk_unit());
    r.serve_range(&request(0, 1)).await.unwrap(); // L1 renews after failed unlink.
    assert_eq!(collect_all(&r).await, 0);
    std::fs::remove_dir(&path).unwrap();
    std::fs::write(&path, [0u8; 16]).unwrap();
    r.page_clock.set(10202);
    assert_eq!(collect_all(&r).await, 16);
}

#[tokio::test]
async fn checkpoint_failure_retries_and_does_not_recreate_empty_directory() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    r.page_clock.set(10000);
    r.serve_range(&request(0, 16)).await.unwrap();
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    std::fs::create_dir(dir.parent().unwrap().join("access.shard")).unwrap();
    assert_eq!(r.checkpoint_access_times().await.failures, 1);
    let shard = crate::page_lifecycle::disk_shard(&id());
    assert!(
        r.page_lifecycle
            .checkpoint_cut(shard, crate::page_access_shard::Preparation::Wait)
            .unwrap()
            .snapshot_required
    );
    std::fs::remove_dir(dir.parent().unwrap().join("access.shard")).unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    r.page_clock.set(10101);
    collect_all(&r).await;
    assert_eq!(r.checkpoint_access_times().await.blocks, 0);
    assert!(!dir.exists());
}

#[tokio::test]
async fn read_pin_blocks_tti_and_capacity_until_resource_is_obtained() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 100);
    r.page_clock.set(10000);
    r.serve_range(&request(0, 16)).await.unwrap();
    let state = r.page_lifecycle.get(&id()).unwrap();
    let read = state.acquire(PageIndex(0)).unwrap();
    r.page_clock.set(10101);
    assert_eq!(collect_all(&r).await, 0);
    r.capacity_bytes = 1;
    r.enforce_capacity().await;
    assert_eq!(r.logical_resident_bytes(), 16);
    drop(read);
    r.enforce_capacity().await;
    assert_eq!(r.logical_resident_bytes(), 0);
    assert_eq!(collect_all(&r).await, 0);
    assert_eq!(r.lru.total_bytes(), 0);
}

#[tokio::test]
async fn full_gc_ignores_deletion_batch_limit_and_preserves_concurrent_sibling_commit() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 100);
    r.page_gc_config.delete_batch_size = 1;
    r.page_clock.set(10000);
    r.serve_range(&request(0, 48)).await.unwrap();
    r.page_clock.set(10101);
    let request = request(48, 16);
    let (report, data) = tokio::join!(r.gc_once(), r.serve_range(&request));
    assert!(report.completed_scan);
    assert_eq!(report.reclaimed, 3);
    assert_eq!(data.unwrap().len(), 16);
    assert!(r.paged.as_ref().unwrap().has_page(&id(), PageIndex(3)));
    assert_eq!(r.resident_bytes(), r.lru.total_bytes());
    assert_eq!(r.logical_resident_bytes(), 16);
}

#[tokio::test]
async fn cancelling_request_cannot_split_commit_transaction() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    let state = r.page_lifecycle.block(&id());
    let gate = state.lock().await;
    let task = {
        let r = r.clone();
        tokio::spawn(async move {
            r.commit_fetched_page(&id(), PageIndex(0), 256, Bytes::from_static(&[7; 16]))
                .await
        })
    };
    for _ in 0..100 {
        if r.page_mutations.active_count() > 0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(r.page_mutations.active_count() > 0);
    task.abort();
    let _ = task.await;
    drop(gate);
    r.drain_page_mutations().await;
    assert!(r.paged.as_ref().unwrap().has_page(&id(), PageIndex(0)));
    assert_eq!(r.logical_resident_bytes(), 16);
    assert_eq!(r.lru.total_bytes(), disk_unit());
}

#[tokio::test]
async fn full_admission_over_partial_pages_preserves_form_and_covers_body() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    r.serve_range(&request(0, 16)).await.unwrap();
    let body = Bytes::from((0..256).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    r.commit_cached_block(&id(), body.clone()).await.unwrap();
    let cached = CachedRangeRequest {
        object: object(),
        version: Version::new("v1"),
        offset: 0,
        len: 256,
    };
    assert_eq!(r.serve_cached(&cached).await.unwrap(), body);
    assert_eq!(r.logical_resident_bytes(), 256);
    assert_eq!(r.lru.total_bytes(), 16 * disk_unit());
}

#[tokio::test]
async fn background_service_collects_without_requests_and_shutdown_appends_ages() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 100);
    r.page_gc_config.interval_ms = 1;
    r.page_clock.set(10000);
    r.serve_range(&request(0, 16)).await.unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    let r = Arc::new(r);
    r.page_clock.set(10101);
    let service = crate::runtime::WorkerBackground::start(
        Worker::standalone(r.clone()),
        &talon_core::WorkerConfig {
            ownership_gc_enabled: false,
            ..Default::default()
        },
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while r.logical_resident_bytes() != 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    r.serve_range(&request(16, 16)).await.unwrap();
    service.shutdown().await;
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    let shard = crate::page_lifecycle::disk_shard(&id());
    let recovered =
        crate::page_access_shard::load(dir.parent().unwrap(), shard, 16, 10_101).unwrap();
    assert_eq!(
        recovered.records[&crate::page_access_shard::standalone(&id())].records,
        [(1, 10_101)].into()
    );
    assert_eq!(r.page_mutations.active_count(), 0);
}

/// Reproducible metadata-scale probe. This deliberately does not model origin I/O
/// or claim end-to-end read throughput. Run with --ignored --nocapture.
#[test]
#[ignore = "manual 100k/1m page metadata and checkpoint scale probe"]
fn page_tti_metadata_scale() {
    use crate::page_access_store::{AccessSnapshot, PageAccessStore};
    use std::hint::black_box;
    fn rss_kib() -> usize {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|s| {
                s.lines()
                    .find(|line| line.starts_with("VmRSS:"))
                    .and_then(|line| line.split_whitespace().nth(1))
                    .and_then(|s| s.parse().ok())
            })
            .unwrap_or(0)
    }
    let sizes = std::env::var("TALON_TTI_BENCH_PAGES")
        .ok()
        .map(|s| vec![s.parse::<usize>().expect("page count")])
        .unwrap_or_else(|| vec![100_000, 1_000_000]);
    for count in sizes {
        assert!(count > 0);
        let root = tempfile::tempdir().unwrap();
        let before_rss = rss_kib();
        let life = PageLifecycle::new();
        let mut blocks = Vec::new();
        let started = Instant::now();
        for b in 0..count.div_ceil(1024) {
            let id = BlockId::new(object(), b as u64 * 16384, 16384, Version::new("v1"));
            let state = life.block(&id);
            for p in 0..1024.min(count - b * 1024) {
                state.register_fixture(PageIndex(p as u32), Some(1000), 1000, true);
            }
            blocks.push(state);
        }
        let build_ms = started.elapsed().as_secs_f64() * 1000.0;
        println!(
            "{{\"pages\":{count},\"rss_before_kib\":{before_rss},\"rss_after_build_kib\":{}}}",
            rss_kib()
        );
        for (scenario, hot_modulus) in [
            ("cold", usize::MAX),
            ("hot", 1),
            ("mixed", 2),
            ("expired", usize::MAX),
        ] {
            for block in &blocks {
                let pages = block.page_keys();
                for p in pages {
                    let age = if hot_modulus != usize::MAX && p as usize % hot_modulus == 0 {
                        1999
                    } else {
                        1000
                    };
                    block.register(PageIndex(p), Some(age), age, false);
                }
            }
            let now = if scenario == "cold" { 1050 } else { 2000 };
            let mut samples = Vec::with_capacity(10000);
            let reads = Instant::now();
            for i in 0..10000 {
                let block = &blocks[i % blocks.len()];
                let started = Instant::now();
                let read = block.acquire(PageIndex(0)).unwrap();
                read.record_access(now - 1);
                drop(read);
                samples.push(started.elapsed().as_nanos() as u64);
            }
            let metadata_ops = 10000.0 / reads.elapsed().as_secs_f64();
            samples.sort_unstable();
            let started = Instant::now();
            let mut cursor = ScanCursor::default();
            let mut expired = 0;
            let mut checked = 0;
            loop {
                let (c, r) = life.scan(&mut cursor, 65536, now, Some(100), usize::MAX);
                expired += c.len();
                checked += r.checked;
                black_box(c);
                if r.completed {
                    break;
                }
            }
            let scan_ms = started.elapsed().as_secs_f64() * 1000.0;
            assert_eq!(checked, count);
            println!("{{\"pages\":{count},\"scenario\":\"{scenario}\",\"build_ms\":{build_ms:.3},\"metadata_ops_s\":{metadata_ops:.0},\"metadata_p99_ns\":{},\"scan_ms\":{scan_ms:.3},\"expired_candidates\":{expired},\"entry_bytes\":{}}}", samples[9900], std::mem::size_of::<crate::page_lifecycle::PageEntry>());
        }
        let started = Instant::now();
        let mut bytes = 0;
        for (i, block) in blocks.iter().enumerate() {
            let dir = root.path().join(i.to_string());
            std::fs::create_dir(&dir).unwrap();
            let snapshot = AccessSnapshot {
                revision: 0,
                sampled_at: 2000,
                records: block
                    .page_keys()
                    .into_iter()
                    .map(|p| (p, block.last_access(p).unwrap()))
                    .collect(),
            };
            bytes +=
                PageAccessStore::checkpoint(&dir, &block.id.materialize(), 16, &snapshot).unwrap();
        }
        println!(
            "{{\"pages\":{count},\"checkpoint_bytes\":{bytes},\"checkpoint_ms\":{:.3}}}",
            started.elapsed().as_secs_f64() * 1000.0
        );
    }
}

#[tokio::test]
async fn stale_gc_candidate_cannot_unlink_a_recommitted_page() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    r.page_clock.set(10000);
    r.serve_range(&request(0, 16)).await.unwrap();
    let state = r.page_lifecycle.get(&id()).unwrap();
    let stale = state.candidate(PageIndex(0)).unwrap();
    r.page_clock.set(10101);
    r.commit_fetched_page(
        &id(),
        PageIndex(0),
        256,
        Bytes::from((0..16).collect::<Vec<u8>>()),
    )
    .await
    .unwrap();
    r.page_clock.set(20000); // New instance is old enough too; token identity still matters.
    assert_eq!(r.evict_page_candidate(stale, 0).await, None);
    assert!(r.paged.as_ref().unwrap().has_page(&id(), PageIndex(0)));
    assert_eq!(r.logical_resident_bytes(), 16);
}

#[tokio::test]
async fn failed_first_candidate_must_not_starve_later_pages() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 100);
    r.page_gc_config.delete_batch_size = 1;
    r.page_clock.set(10000);
    r.serve_range(&request(0, 32)).await.unwrap();
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    std::fs::remove_file(dir.join("0.page")).unwrap();
    std::fs::create_dir(dir.join("0.page")).unwrap();
    r.page_clock.set(10101);
    let report = r.gc_once().await;
    assert!(report.completed_scan);
    assert_eq!(report.checked, 2);
    assert_eq!(report.reclaimed, 1);
    assert!(
        !dir.join("1.page").exists(),
        "healthy expired page is starved by a failing first candidate"
    );
}

#[tokio::test]
async fn capacity_should_skip_protected_page_and_choose_another() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 0);
    r.serve_range(&request(0, 48)).await.unwrap();
    let state = r.page_lifecycle.get(&id()).unwrap();
    let _read = state.acquire(PageIndex(0)).unwrap();
    r.capacity_bytes = 2 * disk_unit();
    r.enforce_capacity().await;
    assert!(
        r.resident_bytes() <= 2 * disk_unit(),
        "capacity enforcement stopped at an ineligible oldest page despite other victims"
    );
}

#[tokio::test]
async fn cancelled_admission_must_finish_capacity_enforcement() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 16, 0);
    r.serve_range(&request(0, 16)).await.unwrap();
    let state = r.page_lifecycle.block(&id());
    let gate = state.lock().await;
    let task = {
        let r = r.clone();
        tokio::spawn(async move {
            r.commit_fetched_page(&id(), PageIndex(1), 256, Bytes::from_static(&[7; 16]))
                .await
        })
    };
    while r.page_mutations.active_count() == 0 {
        tokio::task::yield_now().await;
    }
    task.abort();
    let _ = task.await;
    drop(gate);
    r.drain_page_mutations().await;
    assert!(
        r.resident_bytes() <= disk_unit(),
        "detached admission exceeds capacity after requester cancellation"
    );
}

#[tokio::test]
async fn stale_whole_capacity_candidate_must_recheck_pressure() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 0);
    let a = id();
    let mut b = a.clone();
    b.offset = 256;
    r.commit_cached_block(&a, Bytes::from_static(&[1; 16]))
        .await
        .unwrap();
    r.commit_cached_block(&b, Bytes::from_static(&[2; 16]))
        .await
        .unwrap();
    r.capacity_bytes = disk_unit();
    let pending = r.lru.candidates_to_fit(disk_unit(), &HashSet::new());
    assert_eq!(pending.len(), 1);
    // Another request has already relieved pressure by evicting B.
    r.unlink_units(r.lru.block_candidates(&b), 1).await;
    assert_eq!(r.logical_resident_bytes(), 16);
    let _pin = r.lru.pin_guard(CacheUnit::Whole(a.clone())).unwrap();
    r.unlink_units(pending, 1).await;
    assert_eq!(
        r.logical_resident_bytes(),
        16,
        "stale candidate deletes pinned A after capacity is already satisfied"
    );
}

#[tokio::test]
async fn whole_candidates_recheck_pins_and_recommits_under_pressure() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 0);
    let a = id();
    let mut b = a.clone();
    b.offset = 256;
    r.commit_cached_block(&a, Bytes::from_static(&[1; 16]))
        .await
        .unwrap();
    r.commit_cached_block(&b, Bytes::from_static(&[2; 16]))
        .await
        .unwrap();
    r.capacity_bytes = disk_unit();
    let stale = r.lru.candidates_to_fit(disk_unit(), &HashSet::new());
    let pin = r.lru.pin_guard(CacheUnit::Whole(a.clone())).unwrap();
    r.unlink_units(stale.clone(), 1).await;
    assert_eq!(r.logical_resident_bytes(), 32);
    drop(pin);
    // Keep pressure handling out of this recommit so the stale candidate is
    // tested while the cache is still over capacity.
    r.capacity_bytes = 0;
    r.commit_cached_block(&a, Bytes::from_static(&[1; 16]))
        .await
        .unwrap();
    r.capacity_bytes = disk_unit();
    r.unlink_units(stale, 1).await;
    assert_eq!(r.logical_resident_bytes(), 32);
    assert!(r.cached_block_range(&a, 0, 16).await.unwrap().is_some());
}

#[tokio::test]
async fn cancelled_whole_admission_finishes_capacity_and_paged_fallback() {
    for paged in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let r = runtime(root.path(), false, 16, 0);
        let mut target = id();
        let body;
        if paged {
            r.serve_range(&request(0, 16)).await.unwrap();
            body = Bytes::from((0..32).collect::<Vec<u8>>());
        } else {
            r.commit_cached_block(&id(), Bytes::from_static(&[1; 16]))
                .await
                .unwrap();
            target.offset = 256;
            body = Bytes::from_static(&[2; 16]);
        }
        let state = r.page_lifecycle.block(&target);
        let gate = state.lock().await;
        let task = {
            let r = r.clone();
            let target = target.clone();
            tokio::spawn(async move { r.commit_cached_block(&target, body).await })
        };
        while r.page_mutations.active_count() == 0 {
            tokio::task::yield_now().await;
        }
        task.abort();
        let _ = task.await;
        drop(gate);
        r.drain_page_mutations().await;
        assert_eq!(r.logical_resident_bytes(), 16);
        assert_eq!(r.lru.total_bytes(), disk_unit());
        if paged {
            assert!(r.paged.as_ref().unwrap().has_page(&target, PageIndex(1)));
        } else {
            assert!(r
                .cached_block_range(&target, 0, 16)
                .await
                .unwrap()
                .is_some());
        }
    }
}

#[tokio::test]
async fn capacity_retries_other_victims_after_unlink_failure() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 0);
    r.serve_range(&request(0, 48)).await.unwrap();
    let path = r.paged.as_ref().unwrap().dir_for(&id()).join("0.page");
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    r.capacity_bytes = 2 * disk_unit();
    r.enforce_capacity().await;
    assert_eq!(r.logical_resident_bytes(), 32);
    assert_eq!(r.lru.total_bytes(), 2 * disk_unit());
    // If no candidate can be unlinked, the pass must still terminate.
    r.capacity_bytes = 1;
    tokio::time::timeout(Duration::from_secs(2), r.enforce_capacity())
        .await
        .unwrap();
    assert_eq!(r.logical_resident_bytes(), 16);
}

#[tokio::test]
async fn file_cleanup_runs_independently_of_gc_interval() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 0);
    assert_eq!(r.page_gc_config.interval_ms, 600_000);
    // Keep GC asleep while checking the independently configured hourly cleanup.
    r.page_gc_config.interval_ms = 2 * 3_600_000;
    let r = Arc::new(r);
    r.serve_range(&request(0, 16)).await.unwrap();
    let config = talon_core::WorkerConfig {
        file_cleanup_interval_hours: 1,
        ownership_gc_enabled: false,
        background_scan_batch_size: 1,
        background_delete_max_per_sec: 0,
        ..Default::default()
    };
    let service = crate::runtime::WorkerBackground::start(Worker::standalone(r.clone()), &config);
    // Wait for both startup passes, so removing a newly created orphan requires
    // a later cleanup invocation while GC is still waiting for its next interval.
    tokio::time::timeout(Duration::from_secs(2), async {
        while r.page_gc_metrics.batch_duration.count() == 0
            || r.page_gc_metrics.cleanup_scan_at.get() == 0.0
        {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    let orphan = r
        .paged
        .as_ref()
        .unwrap()
        .dir_for(&id())
        .join("access.meta.tmp.crashed");
    std::fs::write(&orphan, b"partial").unwrap();
    tokio::task::yield_now().await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(59 * 60)).await;
    tokio::time::resume();
    tokio::task::yield_now().await;
    assert!(orphan.exists(), "cleanup must wait for its hourly interval");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(2 * 60)).await;
    tokio::time::resume();
    tokio::time::timeout(Duration::from_secs(2), async {
        while orphan.exists() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    service.shutdown().await;
    assert_eq!(r.page_gc_metrics.scanned.get(), 0);
    assert_eq!(r.logical_resident_bytes(), 16);
}

#[tokio::test]
async fn file_cleanup_completes_a_full_pass_despite_batch_limits() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 0);
    r.page_gc_config.scan_batch_size = 1;
    r.page_gc_config.delete_batch_size = 1;
    r.serve_range(&request(0, 16)).await.unwrap();
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    for suffix in ["first", "second"] {
        std::fs::write(dir.join(format!("access.meta.tmp.{suffix}")), b"partial").unwrap();
    }
    let report = r.cleanup_page_files_once().await;
    assert!(report.completed_scan);
    assert!(report.checked > 1);
    assert_eq!(report.removed, 2);
    assert_eq!(report.errors, 0);
    assert!(dir.join("0.page").exists());
    let next = dir.join("access.meta.tmp.next");
    std::fs::write(&next, b"partial").unwrap();
    let report = r.cleanup_page_files_once().await;
    assert!(report.completed_scan);
    assert_eq!(report.removed, 1);
    assert!(!next.exists());
    assert_eq!(r.logical_resident_bytes(), 16);
}

#[tokio::test]
async fn orphan_cleanup_retries_with_tti_disabled_and_preserves_live_snapshots() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 0);
    r.serve_range(&request(0, 16)).await.unwrap();
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    std::fs::write(dir.join("access.meta"), b"existing checkpoint").unwrap();
    std::fs::write(dir.join("access.meta.tmp.crashed"), b"partial").unwrap();
    r.page_cleanup.lock().await.fail_deletes = true;
    r.recover_page_file_cleanup().await;
    assert!(dir.join("access.meta.tmp.crashed").exists());
    assert!(r.page_gc_metrics.cleanup_errors.get() > 0);
    assert_eq!(r.page_gc_metrics.cleanup_pending.get(), 1.0);
    r.page_cleanup.lock().await.fail_deletes = false;
    r.page_gc_config.interval_ms = 1;
    let r = Arc::new(r);
    let service = crate::runtime::WorkerBackground::start(
        Worker::standalone(r.clone()),
        &talon_core::WorkerConfig {
            ownership_gc_enabled: false,
            ..Default::default()
        },
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while dir.join("access.meta.tmp.crashed").exists() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    service.shutdown().await;
    r.recover_page_file_cleanup().await;
    assert_eq!(r.page_gc_metrics.cleanup_pending.get(), 0.0);
    assert!(r.page_gc_metrics.cleanup_removed.get() > 0);
    assert!(r.page_gc_metrics.cleanup_scan_at.get() > 0.0);
    assert!(dir.join("0.page").exists());
    assert_eq!(
        std::fs::read(dir.join("access.meta")).unwrap(),
        b"existing checkpoint"
    );
    assert_eq!(r.logical_resident_bytes(), 16);
}

#[tokio::test]
async fn orphan_cleanup_covers_unindexed_directories_with_paged_reads_disabled() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("paged/00/0000000000000001.pages");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("access.meta"), b"leftover").unwrap();
    let r = WorkerRuntime::new(
        WholeBlockStore::open(root.path()).unwrap(),
        Arc::new(BlockIndex::new()),
        Arc::new(InFlightLoads::new()),
        Arc::new(Origin::default()),
        256,
        0,
        WorkerMetrics::new(0),
    );
    assert!(r.paged.is_none());
    r.recover_page_file_cleanup().await;
    assert!(!dir.exists());
    // Cleanup after a crash between unlinking the last page and rmdir.
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("block.meta"), b"unreadable identity").unwrap();
    let mut r = r;
    r.page_gc_config.interval_ms = 1;
    let r = Arc::new(r);
    let service = crate::runtime::WorkerBackground::start(
        Worker::standalone(r.clone()),
        &talon_core::WorkerConfig {
            ownership_gc_enabled: false,
            ..Default::default()
        },
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while dir.exists() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    service.shutdown().await;
}

#[tokio::test]
async fn background_cleanup_discovers_startup_residue_without_a_foreground_pass() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 0);
    r.serve_range(&request(0, 16)).await.unwrap();
    let live = r.paged.as_ref().unwrap().dir_for(&id());
    let orphan = root.path().join("paged/00/0000000000000001.pages");
    std::fs::create_dir_all(&orphan).unwrap();
    std::fs::write(orphan.join("block.meta"), b"leftover").unwrap();
    let temporary = live.join("access.meta.tmp.crashed");
    std::fs::write(&temporary, b"partial").unwrap();
    let r = Arc::new(r);
    let service = crate::runtime::WorkerBackground::start(
        Worker::standalone(r.clone()),
        &talon_core::WorkerConfig {
            ownership_gc_enabled: false,
            stale_gc_enabled: false,
            async_eviction_enabled: false,
            file_cleanup_interval_hours: 24,
            ..Default::default()
        },
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while orphan.exists() || temporary.exists() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("first background cleanup must not wait for its daily interval");
    service.shutdown().await;
    assert!(live.join("0.page").exists());
    assert_eq!(r.logical_resident_bytes(), 16);
}

#[tokio::test]
async fn orphan_cleanup_waits_for_active_checkpoint_and_commit_gate() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 0);
    r.serve_range(&request(0, 16)).await.unwrap();
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    let state = r.page_lifecycle.block(&id());
    let gate = state.lock().await;
    let tmp = dir.join("access.meta.tmp.inflight");
    std::fs::write(&tmp, b"new checkpoint").unwrap();
    let cleanup = {
        let r = r.clone();
        tokio::spawn(async move { r.recover_page_file_cleanup().await })
    };
    while r.page_mutations.active_count() == 0 {
        tokio::task::yield_now().await;
    }
    assert!(tokio::time::timeout(Duration::from_millis(20), async {
        while !cleanup.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .is_err());
    assert!(tmp.exists());
    std::fs::rename(&tmp, dir.join("access.meta")).unwrap();
    drop(gate);
    tokio::time::timeout(Duration::from_secs(2), cleanup)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        std::fs::read(dir.join("access.meta")).unwrap(),
        b"new checkpoint"
    );
    assert!(dir.join("0.page").exists());
}

#[tokio::test]
async fn stopped_checkpoint_leaves_private_file_for_admitted_orphan_cleanup() {
    use super::page_maintenance::BEFORE_ACCESS_SAMPLE;
    use crate::page_access_shard::{FILE_NAME, TEMP_PREFIX};
    use std::{cell::RefCell, rc::Rc};

    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 100);
    r.fallback_background_io = Arc::new(tokio::sync::Semaphore::new(1));
    let block = id();
    let shard = crate::page_lifecycle::disk_shard(&block);
    r.page_clock.set(10_000);
    let payload = r.serve_range(&request(0, 16)).await.unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    let dir = r.paged.as_ref().unwrap().dir_for(&block);
    let dir = dir.parent().unwrap();
    let saved = dir.join(FILE_NAME);
    let baseline = std::fs::read(&saved).unwrap();
    r.page_lifecycle.begin_checkpoint_snapshot(shard);

    let (stop, stopped) = tokio::sync::watch::channel(false);
    for _ in 0..shard {
        r.checkpoint_periodic(&stopped).await;
    }
    let slots = r.background_io_slots().clone();
    let held = Rc::new(RefCell::new(None));
    let hold_at_sample = held.clone();
    BEFORE_ACCESS_SAMPLE.with(|probe| {
        probe.replace(Some(Box::new(move || {
            *hold_at_sample.borrow_mut() = Some(slots.try_acquire_owned().unwrap());
            stop.send_replace(true);
        })));
    });
    let ((), ()) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(
            r.checkpoint_periodic(&stopped),
            tokio::time::sleep(Duration::from_millis(10)),
        )
    })
    .await
    .unwrap();
    assert_eq!(r.background_io_slots().available_permits(), 0);
    tokio::time::timeout(Duration::from_secs(2), r.drain_page_mutations())
        .await
        .expect("checkpoint drain must finish while the I/O slot is held");

    let orphan = dir
        .read_dir()
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(TEMP_PREFIX)
        })
        .expect("the stopped snapshot is an orphan");
    drop(held.borrow_mut().take().unwrap());
    drop(r);

    let mut r = runtime(root.path(), false, 0, 100);
    r.fallback_background_io = Arc::new(tokio::sync::Semaphore::new(1));
    let held = r.background_io_slots().try_acquire().unwrap();
    let cleanup = r.cleanup_page_files_once();
    tokio::pin!(cleanup);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut cleanup)
            .await
            .is_err()
    );
    assert!(orphan.exists());
    assert_eq!(std::fs::read(&saved).unwrap(), baseline);
    assert_eq!(r.page_lifecycle.block(&block).last_access(0), Some(10_000));
    assert!(matches!(
        r.serve(&request(0, 16)).await.unwrap(),
        ServeOutcome::Sendfile(_)
    ));
    assert_eq!(r.serve_range(&request(0, 16)).await.unwrap(), payload);
    assert!(orphan.exists());
    drop(held);
    let cleanup = tokio::time::timeout(Duration::from_secs(2), cleanup)
        .await
        .unwrap();
    assert!(cleanup.removed > 0);
    assert!(!orphan.exists());
    assert_eq!(std::fs::read(saved).unwrap(), baseline);
}

#[test]
fn orphan_cleanup_recovers_sigkill_at_checkpoint_boundaries() {
    const ROOT: &str = "TALON_CHECKPOINT_CRASH_ROOT";
    if let Some(root) = std::env::var_os(ROOT) {
        let root = std::path::PathBuf::from(root);
        let _lease = crate::page_access_store::CacheRootLock::acquire(&root).unwrap();
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let r = runtime(&root, false, 0, 100);
            if std::env::var("TALON_CHECKPOINT_CRASH_STAGE").as_deref() == Ok("after_log_rename") {
                r.page_clock.set(10_000);
            }
            r.serve_range(&request(0, 16)).await.unwrap();
            // Parent kills at the injected disk mutation boundary.
            if std::env::var("TALON_CHECKPOINT_CRASH_STAGE").as_deref() == Ok("last_page_unlink") {
                r.page_clock.set(r.page_clock.now() + 101);
                r.gc_once().await;
            } else {
                let shard = crate::page_lifecycle::disk_shard(&id());
                r.page_lifecycle.begin_checkpoint_snapshot(shard);
                r.checkpoint_access_times().await;
            }
            panic!("checkpoint did not stop at the crash boundary");
        });
        return;
    }
    for stage in [
        "file_sync",
        "rename",
        "directory_sync",
        "after_log_rename",
        "last_page_unlink",
    ] {
        let root = tempfile::tempdir().unwrap();
        let ready = root.path().join("crash-ready");
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let _lease = crate::page_access_store::CacheRootLock::acquire(root.path()).unwrap();
            let r = runtime(root.path(), false, 0, 100);
            if stage == "after_log_rename" {
                r.page_clock.set(9_000);
            }
            r.serve_range(&request(0, 16)).await.unwrap();
            assert_eq!(r.checkpoint_access_times().await.blocks, 1);
        });
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "runtime::page_tti_tests::orphan_cleanup_recovers_sigkill_at_checkpoint_boundaries",
                "--nocapture",
            ])
            .env(ROOT, root.path())
            .env("TALON_CHECKPOINT_CRASH_STAGE", stage)
            .env("TALON_CHECKPOINT_CRASH_READY", &ready)
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ready.exists() && Instant::now() < deadline {
            if child.try_wait().unwrap().is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let reached = ready.exists();
        let _ = child.kill();
        child.wait().unwrap();
        assert!(reached, "child did not reach {stage}");
        rt.block_on(async {
            // SIGKILL also releases the exclusive root lease.
            let _lease = crate::page_access_store::CacheRootLock::acquire(root.path()).unwrap();
            for restart in 0..2 {
                let r = runtime(root.path(), false, 0, 100);
                r.recover_page_file_cleanup().await;
                let paged = r.paged.as_ref().unwrap();
                let dir = paged.dir_for(&id());
                if stage == "last_page_unlink" {
                    assert!(!dir.exists());
                    assert_eq!(r.logical_resident_bytes(), 0);
                    continue;
                }
                assert!(dir.join("0.page").exists());
                assert!(std::fs::read_dir(&dir)
                    .unwrap()
                    .all(|e| { !e.unwrap().file_name().to_string_lossy().contains(".tmp.") }));
                assert!(std::fs::read_dir(dir.parent().unwrap()).unwrap().all(|e| !e
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("access.shard.tmp.")));
                let mut recovery = crate::page_access_shard::load(
                    dir.parent().unwrap(),
                    crate::page_lifecycle::disk_shard(&id()),
                    16,
                    r.page_clock.now(),
                )
                .unwrap();
                assert!(!recovery.corrupt);
                if stage == "after_log_rename" && restart == 0 {
                    use crate::page_access_store::FAIL_CHECKPOINT;

                    let log = dir
                        .parent()
                        .unwrap()
                        .join(crate::page_access_shard::LOG_NAME);
                    let before = std::fs::read(&log).unwrap();
                    assert_eq!(recovery.journal.log_bytes, before.len() as u64);
                    let block = r.page_lifecycle.block(&id());
                    assert_eq!(block.last_access(0), Some(10_000));
                    let deadline = || tokio::time::Instant::now() + Duration::from_secs(2);

                    r.page_clock.set(20_000);
                    r.serve_range(&request(0, 1)).await.unwrap();
                    FAIL_CHECKPOINT.with(|fault| fault.set(Some("recovered_log_directory_sync")));
                    let bytes = r.checkpoint_pages_on_shutdown(deadline(), 1024).await;
                    FAIL_CHECKPOINT.with(|fault| fault.set(None));
                    assert_eq!(bytes, 0);
                    assert_eq!(std::fs::read(&log).unwrap(), before);
                    assert!(block.dirty().is_some());
                    assert!(r.checkpoint_pages_on_shutdown(deadline(), 1024).await > 0);
                    assert!(block.dirty().is_none());

                    // Subsequent appends in this process have no directory barrier.
                    r.page_clock.set(30_000);
                    r.serve_range(&request(0, 1)).await.unwrap();
                    FAIL_CHECKPOINT.with(|fault| fault.set(Some("recovered_log_directory_sync")));
                    let bytes = r.checkpoint_pages_on_shutdown(deadline(), 1024).await;
                    FAIL_CHECKPOINT.with(|fault| fault.set(None));
                    assert!(bytes > 0);
                } else if stage == "after_log_rename" {
                    assert_eq!(r.page_lifecycle.block(&id()).last_access(0), Some(30_000));
                }
                assert_eq!(
                    recovery
                        .records
                        .remove(&crate::page_access_shard::standalone(&id()))
                        .unwrap()
                        .records
                        .len(),
                    1
                );
                assert_eq!(
                    r.serve_range(&request(0, 16)).await.unwrap(),
                    Bytes::from((0..16).collect::<Vec<u8>>())
                );
            }
        });
    }
}

#[tokio::test]
#[allow(clippy::await_holding_lock)] // Prove dirty flush never locks a cold sibling.
async fn shard_checkpoint_preserves_clean_blocks_migrates_legacy_and_drops_deleted_records() {
    use crate::page_access_store::{AccessSnapshot, PageAccessStore};
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 1000);
    r.page_clock.set(10000);
    let a = id();
    let b = (0..10000)
        .map(|n| {
            BlockId::new(
                ObjectId::new(Backend::S3, "bucket", format!("other-{n}")),
                0,
                256,
                Version::new("v1"),
            )
        })
        .find(|b| crate::page_lifecycle::disk_shard(b) == crate::page_lifecycle::disk_shard(&a))
        .unwrap();
    for block in [&a, &b] {
        r.commit_fetched_page(block, PageIndex(0), 256, Bytes::from(vec![1; 16]))
            .await
            .unwrap();
        PageAccessStore::checkpoint(
            &r.paged.as_ref().unwrap().dir_for(block),
            block,
            16,
            &AccessSnapshot {
                revision: 1,
                sampled_at: 10000,
                records: vec![(0, 10000)],
            },
        )
        .unwrap();
    }
    drop(r);
    let r = runtime(root.path(), false, 0, 1000);
    r.page_clock.set(10010);
    assert_eq!(
        r.page_lifecycle.get(&b).unwrap().last_access(0),
        Some(10000)
    );
    assert_eq!(r.checkpoint_access_times().await.blocks, 2);
    r.page_lifecycle
        .get(&a)
        .unwrap()
        .acquire(PageIndex(0))
        .unwrap()
        .record_access(10010);
    let cold = r.page_lifecycle.get(&b).unwrap();
    let rows = cold.hold_rows();
    let held = rows.write().unwrap();
    let report = tokio::time::timeout(Duration::from_secs(1), r.checkpoint_access_times()).await;
    drop(held);
    assert_eq!(report.expect("dirty flush must skip cold blocks").blocks, 1);
    let dir = r.paged.as_ref().unwrap().dir_for(&a);
    let load = || {
        crate::page_access_shard::load(
            dir.parent().unwrap(),
            crate::page_lifecycle::disk_shard(&a),
            16,
            20000,
        )
        .unwrap()
    };
    assert_eq!(
        load().records[&crate::page_access_shard::standalone(&b)].records[&0],
        10000,
        "clean block must survive a sibling checkpoint"
    );
    let candidate = r
        .page_lifecycle
        .get(&a)
        .unwrap()
        .candidate(PageIndex(0))
        .unwrap();
    r.evict_page_candidate(candidate, 2).await.unwrap();
    r.checkpoint_access_times().await;
    assert!(!load()
        .records
        .contains_key(&crate::page_access_shard::standalone(&a)));
    // A stale legacy record must not override the new shard, even on corruption.
    std::fs::write(dir.parent().unwrap().join("access.shard"), b"corrupt").unwrap();
    drop(r);
    let r = runtime(root.path(), false, 0, 1000);
    assert_eq!(r.page_lifecycle.get(&b).unwrap().last_access(0), None);
}

#[tokio::test]
async fn index_lifecycle_handle_survives_read_delete_recreate_races() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), true, 0, 100);
    r.serve_range(&request(0, 16)).await.unwrap();
    let state = r.page_lifecycle.get(&id()).unwrap();
    let candidate = state.candidate(PageIndex(0)).unwrap();
    let read = r
        .index
        .page_reads_and_touch(&id(), PageIndex(0), PageIndex(1))
        .unwrap();
    assert!(r.evict_page_candidate(candidate.clone(), 2).await.is_none());
    drop(read);
    assert!(r.evict_page_candidate(candidate.clone(), 2).await.is_some());
    assert!(r
        .index
        .page_reads_and_touch(&id(), PageIndex(0), PageIndex(1))
        .is_none());

    r.serve_range(&request(0, 16)).await.unwrap();
    assert!(r.evict_page_candidate(candidate, 2).await.is_none());
    assert!(state.acquire(PageIndex(0)).is_some());
    let newer = state.candidate(PageIndex(0)).unwrap();
    r.evict_page_candidate(newer.clone(), 2).await.unwrap();
    assert!(r.page_lifecycle.get(&id()).is_none());
    r.serve_range(&request(0, 16)).await.unwrap();
    assert!(r
        .index
        .page_reads_and_touch(&id(), PageIndex(0), PageIndex(1))
        .is_some());
    assert!(r.evict_page_candidate(newer, 2).await.is_none());
}

#[tokio::test]
async fn cancelled_shard_checkpoint_keeps_publication_owned_and_serialized() {
    let root = tempfile::tempdir().unwrap();
    let r = Arc::new(runtime(root.path(), false, 0, 100));
    r.serve_range(&request(0, 16)).await.unwrap();
    let gate = r
        .page_lifecycle
        .checkpoint_gate(crate::page_lifecycle::disk_shard(&id()));
    // Hold the async gate until the caller has been cancelled.
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let holder = tokio::spawn(async move {
        let _guard = gate.lock().await;
        ready_tx.send(()).unwrap();
        release_rx.await.unwrap();
    });
    ready_rx.await.unwrap();
    let worker = r.clone();
    let caller = tokio::spawn(async move { worker.checkpoint_access_times().await });
    while r.page_mutations.active_count() == 0 {
        tokio::task::yield_now().await;
    }
    caller.abort();
    assert_eq!(
        r.checkpoint_access_times().await.blocks,
        0,
        "cancelled caller must not release checkpoint serialization"
    );
    release_tx.send(()).unwrap();
    holder.await.unwrap();
    r.drain_page_mutations().await;
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    let recovered = crate::page_access_shard::load(
        dir.parent().unwrap(),
        crate::page_lifecycle::disk_shard(&id()),
        16,
        r.page_clock.now(),
    )
    .unwrap();
    assert_eq!(
        recovered.records[&crate::page_access_shard::standalone(&id())]
            .records
            .len(),
        1
    );
    assert!(r.page_lifecycle.get(&id()).unwrap().dirty().is_none());
}

#[tokio::test]
async fn recovery_ignores_obsolete_ages_and_cleanup_protects_active_shard_temp() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    r.serve_range(&request(0, 16)).await.unwrap();
    r.checkpoint_access_times().await;
    let shard = crate::page_lifecycle::disk_shard(&id());
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    // Model a crash after the final file disappeared but before checkpoint.
    r.paged
        .as_ref()
        .unwrap()
        .delete_block_async(&id())
        .await
        .unwrap();
    drop(r);
    let r = runtime(root.path(), false, 0, 100);
    assert_eq!(r.checkpoint_access_times().await.bytes, 0);
    assert!(r.page_lifecycle.get(&id()).is_none());
    drop(r);
    let r = runtime(root.path(), false, 0, 0);
    let temp = dir.parent().unwrap().join("access.shard.tmp.active");
    std::fs::write(&temp, b"partial").unwrap();
    let gate = r.page_lifecycle.checkpoint_gate(shard);
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let holder = tokio::spawn(async move {
        let _guard = gate.lock().await;
        ready_tx.send(()).unwrap();
        release_rx.await.unwrap();
    });
    ready_rx.await.unwrap();
    r.recover_page_file_cleanup().await;
    assert!(temp.exists());
    release_tx.send(()).unwrap();
    holder.await.unwrap();
    r.recover_page_file_cleanup().await;
    assert!(!temp.exists());
    assert!(
        dir.parent().unwrap().join("access.shard").exists(),
        "empty snapshot prevents legacy fallback"
    );
}

#[test]
fn maintenance_rate_waits_release_blocking_threads_and_survive_caller_cancellation() {
    // One blocking thread makes a sleeping disk job starve unrelated filesystem work.
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(async {
            for checkpoint in [false, true] {
                let root = tempfile::tempdir().unwrap();
                let mut worker = runtime(root.path(), false, 0, 100);
                worker.serve_range(&request(0, 16)).await.unwrap();
                let budget = crate::background::BackgroundBudget::new(&talon_core::WorkerConfig {
                    background_io_concurrency: 1,
                    background_io_max_mb_per_sec: 1,
                    background_delete_max_per_sec: 1,
                    ..Default::default()
                });
                // Reserve time without waiting, so both jobs have a long pacing wait.
                if checkpoint {
                    assert!(futures::poll!(std::pin::pin!(budget.bytes(2_000_000))).is_pending());
                } else {
                    assert!(futures::poll!(std::pin::pin!(budget.delete())).is_pending());
                }
                worker.background_budget = Some(budget.clone());
                let worker = Arc::new(worker);
                let dir = worker.paged.as_ref().unwrap().dir_for(&id());
                let orphan = dir.join("access.meta.tmp.crashed");
                std::fs::write(&orphan, b"partial").unwrap();
                let digest =
                    u64::from_str_radix(dir.file_stem().unwrap().to_str().unwrap(), 16).unwrap();
                let directory_gate = worker.page_lifecycle.directory_gate(digest);
                let caller_worker = worker.clone();
                let caller = tokio::spawn(async move {
                    if checkpoint {
                        assert_eq!(caller_worker.checkpoint_access_times().await.failures, 0);
                    } else {
                        caller_worker.recover_page_file_cleanup().await;
                    }
                });
                tokio::time::timeout(Duration::from_secs(1), async {
                    loop {
                        let waiting = if checkpoint {
                            std::fs::read_dir(dir.parent().unwrap())
                                .unwrap()
                                .any(|entry| {
                                    entry
                                        .unwrap()
                                        .file_name()
                                        .to_str()
                                        .unwrap()
                                        .starts_with(crate::page_access_shard::TEMP_PREFIX)
                                })
                        } else {
                            worker.page_mutations.active_count() > 0
                                && budget.charged_deletes() == 2
                        };
                        if waiting {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                })
                .await
                .unwrap();
                if !checkpoint {
                    let guard =
                        tokio::time::timeout(Duration::from_millis(250), directory_gate.read())
                            .await
                            .expect("cleanup must release directory stripes during pacing");
                    drop(guard);
                }
                // The runtime and its only blocking thread remain usable during pacing.
                tokio::time::timeout(
                    Duration::from_millis(250),
                    tokio::task::spawn_blocking(|| ()),
                )
                .await
                .unwrap()
                .unwrap();
                assert!(
                    !caller.is_finished(),
                    "maintenance must still obey its rate budget"
                );
                caller.abort();
                assert!(caller.await.unwrap_err().is_cancelled());
                assert_eq!(
                    budget.available_io(),
                    1,
                    "pacing does not occupy the shared I/O slot"
                );
                tokio::time::timeout(Duration::from_secs(5), worker.drain_page_mutations())
                    .await
                    .unwrap();
                assert_eq!(budget.available_io(), 1);
                assert!(dir.join("0.page").exists());
                if checkpoint {
                    let recovered = crate::page_access_shard::load(
                        dir.parent().unwrap(),
                        crate::page_lifecycle::disk_shard(&id()),
                        16,
                        worker.page_clock.now(),
                    )
                    .unwrap();
                    assert!(!recovered.corrupt);
                    assert_eq!(
                        recovered.records[&crate::page_access_shard::standalone(&id())]
                            .records
                            .len(),
                        1
                    );
                } else {
                    assert!(!orphan.exists());
                }
            }
        });
}

/// Metadata only: no payload files, origin traffic, or end-to-end throughput claim.
#[tokio::test]
#[ignore = "manual million-page access journal probe"]
async fn page_access_journal_scale() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 1000);
    r.page_clock.set(10000);
    let mut blocks = Vec::new();
    for b in 0..1000 {
        let id = BlockId::new(object(), b * 16000, 16000, Version::new("v1"));
        std::fs::create_dir_all(r.paged.as_ref().unwrap().dir_for(&id).parent().unwrap()).unwrap();
        let block = r.page_lifecycle.block(&id);
        for page in 0..1000 {
            block.register_fixture(PageIndex(page), Some(10000), 10000, true);
        }
        blocks.push(block);
    }
    let started = Instant::now();
    let base = r.checkpoint_access_times().await;
    let base_ms = started.elapsed().as_millis();
    assert_eq!(base.failures, 0);
    assert_eq!(base.blocks, 1000);
    r.page_clock.set(10100);
    for block in blocks.iter().take(10) {
        for page in 0..1000 {
            block.acquire(PageIndex(page)).unwrap().record_access(10100);
        }
    }
    let started = Instant::now();
    let delta = r.checkpoint_access_times().await;
    let delta_ms = started.elapsed().as_millis();
    assert_eq!(delta.failures, 0);
    assert_eq!(delta.blocks, 10);
    assert!(delta.bytes < base.bytes / 50);
    let clean = r.checkpoint_access_times().await;
    assert_eq!(clean.bytes, 0);
    assert_eq!(clean.blocks, 0);
    println!("pages=1000000 dirty_pages=10000 dirty_blocks=10 base_bytes={} delta_bytes={} base_ms={base_ms} delta_ms={delta_ms}", base.bytes, delta.bytes);
}

#[tokio::test]
async fn dynamic_tti_enables_resizes_and_disables_collection_without_losing_access() {
    let root = tempfile::tempdir().unwrap();
    let r = Arc::new(runtime(root.path(), false, 0, 0));
    let mut dynamic = crate::dynamic_config::DynamicConfig::default();
    let snapshot = |hours| {
        format!(
            "page_tti_hours = {hours}
rate_limits = {{ enabled = false }}
"
        )
    };
    r.page_clock.set(10_000);
    r.serve_range(&request(0, 16)).await.unwrap();
    r.page_clock.set(4_000_000);
    assert_eq!(r.gc_once().await.reclaimed, 0);
    r.serve_range(&request(0, 16)).await.unwrap();
    assert!(dynamic.apply_runtime(&snapshot(1), &r));
    assert_eq!(r.gc_once().await.reclaimed, 0);
    assert_eq!(r.page_gc_metrics.tti_seconds.get(), 3600.0);
    r.page_clock.set(7_600_001);
    assert!(dynamic.apply_runtime(&snapshot(2), &r));
    assert_eq!(r.gc_once().await.reclaimed, 0);
    assert!(dynamic.apply_runtime(&snapshot(1), &r));
    // An already selected deletion must check the current setting after waiting.
    let mut cursor = ScanCursor::default();
    let (candidates, _) =
        r.page_lifecycle
            .scan(&mut cursor, 4096, r.page_clock.now(), Some(3_600_000), 64);
    let candidate = candidates.into_iter().next().expect("idle candidate");
    let permit = r
        .background_io_slots()
        .clone()
        .acquire_many_owned(r.page_gc_config.io_concurrency as u32)
        .await
        .unwrap();
    let w = r.clone();
    let mut deletion = tokio::spawn(async move { w.evict_page_candidate(candidate, 0).await });
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut deletion)
            .await
            .is_err()
    );
    assert!(dynamic.apply_runtime(&snapshot(0), &r));
    drop(permit);
    assert!(deletion.await.unwrap().is_none());
    assert_eq!(r.gc_once().await.reclaimed, 0);
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    assert!(dynamic.apply_runtime(&snapshot(1), &r));
    assert_eq!(r.gc_once().await.reclaimed, 1);
}

#[tokio::test]
async fn disabled_tti_restores_checkpointed_access_after_restart() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 0);
    r.page_clock.set(10_000);
    r.serve_range(&request(0, 16)).await.unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    drop(r);
    let r = runtime(root.path(), false, 0, 0);
    let state = r.page_lifecycle.get(&id()).unwrap();
    assert_eq!(state.last_access(0), Some(10_000));
    assert_eq!(r.gc_once().await.reclaimed, 0);
}

#[tokio::test]
async fn paged_constructor_checkpoints_and_restores_access() {
    let root = tempfile::tempdir().unwrap();
    let open = || {
        runtime_with_paged_store(root.path(), false, 0)
            .with_page_gc(PageGcConfig {
                tti_ms: 0,
                checkpoint_interval_ms: 10,
                ..Default::default()
            })
            .unwrap()
    };
    let worker = open();
    worker.page_clock.set(10_000);
    worker.serve_range(&request(0, 16)).await.unwrap();
    let checkpoint = worker.checkpoint_access_times().await;
    assert_eq!(checkpoint.failures, 0);
    assert_eq!(checkpoint.blocks, 1);
    drop(worker);

    let worker = open();
    let page = worker.page_lifecycle.get(&id()).unwrap();
    assert_eq!(page.last_access(0), Some(10_000));
    worker.page_clock.set(10_001);
    let mut dynamic = crate::dynamic_config::DynamicConfig::default();
    assert!(dynamic.apply_runtime(
        "page_tti_hours = 1\nrate_limits = { enabled = false }\n",
        &worker,
    ));
    assert_eq!(worker.current_tti_ms(), 3_600_000);
    assert_eq!(worker.gc_once().await.reclaimed, 0);
}

#[tokio::test]
async fn scheduled_page_checkpoint_stops_waiting_for_io_and_keeps_dirty_work() {
    let root = tempfile::tempdir().unwrap();
    let mut worker = runtime(root.path(), false, 0, 1000);
    let budget = crate::background::BackgroundBudget::new(&talon_core::WorkerConfig {
        background_io_concurrency: 1,
        ..Default::default()
    });
    worker.background_budget = Some(budget.clone());
    let block = checkpoint_block(0);
    worker
        .commit_fetched_page(&block, PageIndex(0), 4096, Bytes::from_static(&[7; 16]))
        .await
        .unwrap();
    let permit = budget.io_slots().try_acquire().unwrap();
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let caller = worker.clone();
    let tick = tokio::spawn(async move { caller.checkpoint_periodic(&stopped).await });
    tokio::time::timeout(Duration::from_secs(2), async {
        while worker.page_mutations.active_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    stop.send_replace(true);
    tokio::time::timeout(Duration::from_secs(2), tick)
        .await
        .unwrap()
        .unwrap();
    assert!(worker.page_lifecycle.block(&block).dirty().is_some());
    assert_eq!(worker.page_mutations.active_count(), 0);
    drop(permit);
    assert_eq!(worker.checkpoint_access_times().await.blocks, 1);
}

#[tokio::test]
async fn shutdown_missing_shard_waits_for_admission_without_spending_bytes() {
    use crate::page_access_shard::{Flush, BEFORE_DIRECTORY_PROBE};

    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 100);
    r.fallback_background_io = Arc::new(tokio::sync::Semaphore::new(1));
    let block = checkpoint_block(0);
    r.page_clock.set(10_000);
    r.commit_fetched_page(&block, PageIndex(0), 4096, Bytes::from_static(&[8; 16]))
        .await
        .unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    r.page_lifecycle
        .block(&block)
        .register_fixture(PageIndex(0), Some(20_000), 20_000, true);
    let shard = r.paged.as_ref().unwrap().root().join("00");
    std::fs::remove_dir_all(&shard).unwrap();

    let (started, mut probe) = tokio::sync::oneshot::channel();
    BEFORE_DIRECTORY_PROBE.with(|hook| {
        hook.replace(Some(Box::new(|| started.send(()).unwrap())));
    });
    let held = r.background_io_slots().try_acquire().unwrap();
    let flush = Flush::shutdown(tokio::time::Instant::now() + Duration::from_secs(2), 64);
    let checkpoint = r.flush_shutdown_access(&flush);
    tokio::pin!(checkpoint);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut checkpoint)
            .await
            .is_err()
    );
    assert_eq!(
        probe.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    );
    drop(held);
    let report = checkpoint.await;
    assert_eq!(
        (report.bytes, report.failures, flush.byte_limit()),
        (0, 0, 64)
    );
    probe.await.unwrap();
    assert!(!shard.exists());
}

#[tokio::test]
async fn page_shutdown_flush_obeys_the_deadline_and_byte_budget() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 1000);
    r.page_clock.set(10_000);
    r.serve_range(&request(0, 16)).await.unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    let snapshot = dir
        .parent()
        .unwrap()
        .join(crate::page_access_shard::FILE_NAME);
    let log = dir
        .parent()
        .unwrap()
        .join(crate::page_access_shard::LOG_NAME);
    let base = std::fs::read(&snapshot).unwrap();
    let old_log = std::fs::read(&log).unwrap();
    r.page_clock.set(10_001);
    r.serve_range(&request(0, 1)).await.unwrap();

    let permits = r.background_io_slots().available_permits() as u32;
    let permit = r.background_io_slots().try_acquire_many(permits).unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(25);
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(1),
            r.checkpoint_pages_on_shutdown(deadline, 1024)
        )
        .await
        .unwrap(),
        0
    );
    drop(permit);
    assert_eq!(
        r.checkpoint_pages_on_shutdown(tokio::time::Instant::now() + Duration::from_secs(1), 1)
            .await,
        0
    );
    assert_eq!(std::fs::read(&log).unwrap(), old_log);
    assert!(r.page_lifecycle.block(&id()).dirty().is_some());

    let bytes = r
        .checkpoint_pages_on_shutdown(tokio::time::Instant::now() + Duration::from_secs(1), 1024)
        .await;
    assert!(bytes > 0 && bytes <= 1024);
    assert_eq!(std::fs::read(&snapshot).unwrap(), base);
    drop(r);
    let reopened = runtime(root.path(), false, 0, 1000);
    assert_eq!(
        reopened.page_lifecycle.block(&id()).last_access(0),
        Some(10_001)
    );
    assert_eq!(
        reopened.checkpoint_access_times().await.bytes,
        0,
        "healthy recovery must retain the existing checkpoint"
    );
}

#[test]
fn shutdown_checkpoint_records_synced_progress_with_the_blocking_pool_held() {
    use crate::page_access_shard::{self, FRAME_BYTES};
    use std::sync::mpsc;

    fn hold_blocking_worker(release: mpsc::Receiver<()>) {
        let (ready, started) = mpsc::channel();
        tokio::task::spawn_blocking(move || {
            ready.send(()).unwrap();
            let _ = release.recv();
        });
        started.recv_timeout(Duration::from_secs(2)).unwrap();
    }

    const PAGES: u32 = 6000;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    rt.block_on(async {
        let root = tempfile::tempdir().unwrap();
        let r = runtime(root.path(), false, 0, 100);
        let mut wide = id();
        wide.block_size = PAGES * 16;
        let block = r.page_lifecycle.block(&wide);
        let dir = r.paged.as_ref().unwrap().dir_for(&wide);
        let shard_dir = dir.parent().unwrap();
        std::fs::create_dir_all(shard_dir).unwrap();
        for page in 0..PAGES {
            block.register_fixture(PageIndex(page), Some(10_000), 10_000, true);
        }
        assert_eq!(r.checkpoint_access_times().await.blocks, 1);
        let log = shard_dir.join(page_access_shard::LOG_NAME);
        let initial = std::fs::metadata(&log).unwrap().len();
        for page in 0..PAGES {
            block
                .acquire(PageIndex(page))
                .unwrap()
                .record_access_and_release(Some(20_000));
        }

        let (release, held) = mpsc::channel();
        hold_blocking_worker(held);
        let deadline = tokio::time::Instant::now() + Duration::from_millis(30);
        let bytes = tokio::time::timeout(
            Duration::from_secs(2),
            r.checkpoint_pages_on_shutdown(deadline, FRAME_BYTES * 2),
        )
        .await
        .expect("pre-admission work waited for the blocking pool");
        drop(release);
        assert_eq!(bytes, 0);
        assert_eq!(std::fs::metadata(&log).unwrap().len(), initial);

        let (release, held) = mpsc::channel();
        super::page_maintenance::AFTER_ACCESS_FRAME_SYNC.with(|probe| {
            probe.replace(Some(Box::new(|| hold_blocking_worker(held))));
        });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        let bytes = tokio::time::timeout(
            Duration::from_secs(3),
            r.checkpoint_pages_on_shutdown(deadline, FRAME_BYTES * 2),
        )
        .await
        .expect("post-sync work waited for the blocking pool");
        drop(release);
        assert!(bytes > FRAME_BYTES / 2 && bytes <= FRAME_BYTES);
        assert_eq!(
            std::fs::metadata(&log).unwrap().len(),
            initial + bytes as u64
        );
        assert!(block.dirty().is_some());

        assert_eq!(r.checkpoint_access_times().await.failures, 0);
        assert!(block.dirty().is_none());
        let mut updated = 0;
        page_access_shard::recover(
            shard_dir,
            crate::page_lifecycle::disk_shard(&wide),
            16,
            30_000,
            |_, change| {
                if let page_access_shard::Change::Merge(pages) = change {
                    updated += pages.iter().filter(|&&(_, age)| age == 20_000).count();
                }
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            updated, PAGES as usize,
            "retry must preserve the synced prefix"
        );
    });
}

#[tokio::test]
async fn sealed_snapshot_with_an_unknown_page_allows_shutdown_deltas_across_restarts() {
    use crate::page_access_shard::FILE_NAME;

    let root = tempfile::tempdir().unwrap();
    let r = runtime_with_paged_store(root.path(), false, 0);
    r.serve_range(&request(0, 32)).await.unwrap();
    drop(r);

    let r = runtime(root.path(), false, 0, 100);
    r.page_clock.set(10_000);
    r.serve_range(&request(0, 1)).await.unwrap();
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    let snapshot = dir.parent().unwrap().join(FILE_NAME);
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    let base = std::fs::read(&snapshot).unwrap();
    drop(r);

    for age in [10_000, 20_000] {
        let r = runtime(root.path(), false, 0, 100);
        let block = r.page_lifecycle.block(&id());
        assert!(block.has_pages());
        assert_eq!(r.logical_resident_bytes(), 32);
        assert_eq!(block.last_access(0), Some(age));
        assert_eq!(block.last_access(1), None);
        assert_eq!(r.page_gc_metrics.missing.get(), 1);
        assert_eq!(r.checkpoint_access_times().await.bytes, 0);
        r.page_clock.set(age + 10_000);
        r.serve_range(&request(0, 1)).await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        assert!(r.checkpoint_pages_on_shutdown(deadline, 1024).await > 0);
        assert_eq!(std::fs::read(&snapshot).unwrap(), base);
    }
}

#[tokio::test]
async fn shutdown_persists_a_sparse_prefix_of_an_oversized_update() {
    use crate::page_access_shard::{self, FRAME_BYTES};

    const PAGES: u32 = 8192;
    const CHANGED: u32 = 7000;
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    let mut wide = id();
    wide.block_size = (PAGES + 2) * 16;
    let block = r.page_lifecycle.block(&wide);
    let dir = r.paged.as_ref().unwrap().dir_for(&wide);
    let shard_dir = dir.parent().unwrap();
    std::fs::create_dir_all(shard_dir).unwrap();
    for page in 0..PAGES {
        block.register_fixture(PageIndex(page), Some(10_000), 10_000, true);
    }
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    let snapshot = std::fs::read(shard_dir.join(page_access_shard::FILE_NAME)).unwrap();
    let shard = crate::page_lifecycle::disk_shard(&wide);
    let address = page_access_shard::standalone(&wide);
    let replay = || {
        page_access_shard::load(shard_dir, shard, 16, 40_000)
            .unwrap()
            .records
            .remove(&address)
            .unwrap()
            .records
    };
    let deadline = || tokio::time::Instant::now() + Duration::from_secs(5);

    block.register_fixture(PageIndex(PAGES), Some(20_000), 20_000, true);
    block.register_fixture(PageIndex(PAGES + 1), None, 20_000, false);
    let bytes = r.checkpoint_pages_on_shutdown(deadline(), 64).await;
    assert!(bytes > 0 && bytes <= 64);
    let with_addition = replay();
    assert_eq!(with_addition.len(), PAGES as usize + 1);
    for page in 0..PAGES {
        assert_eq!(with_addition[&page], 10_000);
    }
    assert_eq!(with_addition[&PAGES], 20_000);

    for page in 0..CHANGED {
        block
            .acquire(PageIndex(page))
            .unwrap()
            .record_access_and_release(Some(30_000));
    }
    let bytes = r
        .checkpoint_pages_on_shutdown(deadline(), FRAME_BYTES)
        .await;
    assert!(bytes > FRAME_BYTES / 2 && bytes <= FRAME_BYTES);
    let partial = replay();
    let synced = partial.values().filter(|&&age| age == 30_000).count();
    assert!(synced > 0 && synced < CHANGED as usize);
    assert_eq!(partial.len(), PAGES as usize + 1);
    for page in CHANGED..PAGES {
        assert_eq!(partial[&page], 10_000);
    }
    assert_eq!(partial[&PAGES], 20_000);
    assert!(block.dirty().is_some());

    assert_eq!(r.checkpoint_access_times().await.failures, 0);
    let mut written_changes = 0;
    page_access_shard::recover(shard_dir, shard, 16, 40_000, |_, change| {
        if let page_access_shard::Change::Merge(pages) = change {
            written_changes += pages.iter().filter(|&&(_, age)| age == 30_000).count();
        }
    })
    .unwrap()
    .unwrap();
    assert_eq!(
        written_changes, CHANGED as usize,
        "the synced prefix must not be retried"
    );
    assert_eq!(
        replay().values().filter(|&&age| age == 30_000).count(),
        CHANGED as usize
    );
    assert!(block.dirty().is_none());
    assert_eq!(
        std::fs::read(shard_dir.join(page_access_shard::FILE_NAME)).unwrap(),
        snapshot
    );
}

#[tokio::test]
async fn shutdown_syncs_tombstone_before_reused_standalone_address() {
    use crate::page_access_shard::{self, FRAME_BYTES};

    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    r.page_clock.set(10_000);
    r.serve_range(&request(0, 32)).await.unwrap();
    r.checkpoint_access_times().await;
    let paged = r.paged.as_ref().unwrap();
    let dir = paged.dir_for(&id());
    let shard_dir = dir.parent().unwrap();
    let shard = crate::page_lifecycle::disk_shard(&id());
    let address = page_access_shard::standalone(&id());
    assert_eq!(
        page_access_shard::load(shard_dir, shard, 16, 30_000)
            .unwrap()
            .records[&address]
            .records
            .len(),
        2
    );

    paged.delete_block_async(&id()).await.unwrap();
    r.index.remove(&id()).unwrap();
    r.page_clock.set(20_000);
    r.serve_range(&request(0, 16)).await.unwrap();
    let deadline = || tokio::time::Instant::now() + Duration::from_secs(5);
    assert!(r.checkpoint_pages_on_shutdown(deadline(), 24).await > 0);
    let replayed = page_access_shard::load(shard_dir, shard, 16, 30_000).unwrap();
    assert!(!replayed.records.contains_key(&address));
    assert!(r.page_lifecycle.block(&id()).dirty().is_some());
    assert!(
        r.checkpoint_pages_on_shutdown(deadline(), FRAME_BYTES)
            .await
            > 0
    );

    // Both the obsolete page and the old block ages were covered by the
    // tombstone. The reused address has a complete, healthy live view.
    drop(r);
    let reopened = runtime(root.path(), false, 0, 100);
    assert_eq!(
        reopened.page_lifecycle.block(&id()).last_access(0),
        Some(20_000)
    );
    assert_eq!(reopened.checkpoint_access_times().await.bytes, 0);
}

#[tokio::test]
async fn recovered_age_superseded_by_a_valid_delta_does_not_schedule_a_rewrite() {
    use crate::page_access_shard::{self, Flush, Writer};

    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    r.page_clock.set(10_000);
    r.serve_range(&request(0, 16)).await.unwrap();
    r.checkpoint_access_times().await;
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    let shard = crate::page_lifecycle::disk_shard(&id());
    let gate = r.page_lifecycle.checkpoint_gate(shard);
    let mut state = gate.lock().await;
    let address = page_access_shard::standalone(&id());
    let mut writer = Writer::open(
        dir.parent().unwrap(),
        16,
        &mut state,
        false,
        &Flush::Periodic(None),
        None,
        r.background_io_slots(),
    )
    .await
    .unwrap()
    .unwrap();
    writer
        .push_ages(address, &[(0, u64::MAX), (1, 10_000)])
        .await
        .unwrap();
    writer.flush_frame().await.unwrap();
    writer.push_ages(address, &[(0, 20_000)]).await.unwrap();
    writer
        .finish(&mut state, std::future::ready(Ok(())))
        .await
        .unwrap();
    drop(writer);
    drop(state);
    drop(r);

    let reopened = runtime(root.path(), false, 0, 100);
    assert_eq!(
        reopened.page_lifecycle.block(&id()).last_access(0),
        Some(20_000)
    );
    assert_eq!(reopened.checkpoint_access_times().await.bytes, 0);
}

#[tokio::test(flavor = "current_thread")]
async fn shutdown_checkpoint_skips_contended_directory_and_shard_without_stalling_timer() {
    use std::sync::{atomic::AtomicBool, mpsc};

    for hold_directory in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let r = runtime(root.path(), false, 0, 100);
        r.page_clock.set(10_000);
        r.serve_range(&request(0, 16)).await.unwrap();
        r.checkpoint_access_times().await;
        r.page_clock.set(20_000);
        r.serve_range(&request(0, 16)).await.unwrap();

        let shard = crate::page_lifecycle::disk_shard(&id());
        let index = r.index.clone();
        let lifecycle = r.page_lifecycle.clone();
        let (ready, locked) = mpsc::channel();
        let (release, hold) = mpsc::channel();
        let released = Arc::new(AtomicBool::new(false));
        let complete = released.clone();
        let thread = std::thread::spawn(move || {
            let wait = || {
                ready.send(()).unwrap();
                let _ = hold.recv_timeout(Duration::from_secs(2));
                complete.store(true, Ordering::Release);
            };
            if hold_directory {
                index.with_directory_writer(|_| wait());
            } else {
                lifecycle.with_checkpoint_state_locked(shard, wait);
            }
        });
        locked.recv().unwrap();
        let now = tokio::time::Instant::now();
        let deadline = now + Duration::from_millis(100);
        let (_, bytes) = tokio::join!(
            tokio::time::sleep(Duration::from_millis(20)),
            r.checkpoint_pages_on_shutdown(deadline, 1024)
        );
        let elapsed = now.elapsed();
        let contended = !released.load(Ordering::Acquire);
        let _ = release.send(());
        thread.join().unwrap();
        assert!(
            contended,
            "the timer and shutdown must complete while the lock is held"
        );
        assert!(elapsed < Duration::from_secs(1), "{elapsed:?}");
        assert_eq!(bytes, 0);
        assert!(r.page_lifecycle.block(&id()).dirty().is_some());
        assert!(
            r.checkpoint_pages_on_shutdown(
                tokio::time::Instant::now() + Duration::from_secs(1),
                1024
            )
            .await
                > 0
        );
    }
}

#[tokio::test]
async fn checkpoint_wide_block_deletion_fits_in_one_frame_without_replacing_survivor_ages() {
    use crate::page_access_shard::{self, FILE_NAME, FRAME_BYTES};
    const PAGES: u32 = 6_000;
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    let wide = BlockId {
        block_size: PAGES * 16,
        ..id()
    };
    let block = r.page_lifecycle.block(&wide);
    let dir = r.paged.as_ref().unwrap().dir_for(&wide);
    let shard_dir = dir.parent().unwrap();
    std::fs::create_dir_all(shard_dir).unwrap();
    for page in 0..PAGES {
        block.register_fixture(PageIndex(page), Some(10_000), 10_000, true);
    }
    assert!(r.checkpoint_access_times().await.bytes > FRAME_BYTES as u64);
    let base = std::fs::read(shard_dir.join(FILE_NAME)).unwrap();
    let shard = crate::page_lifecycle::disk_shard(&wide);
    let address = page_access_shard::standalone(&wide);
    let replay = || {
        page_access_shard::load(shard_dir, shard, 16, 30_000)
            .unwrap()
            .records
            .remove(&address)
            .unwrap()
            .records
    };

    assert!(r.index.clear_page(&wide, PageIndex(2)));
    let deletion = r.page_lifecycle.checkpoint_backlog();
    assert_eq!(
        (
            deletion.dirty_blocks,
            deletion.pending_deletions,
            deletion.pending_rebuilds
        ),
        (0, 1, 0)
    );
    assert!(deletion.oldest_structural.is_some());
    block.register_fixture(PageIndex(2), Some(20_000), 20_000, true);
    let deadline = || tokio::time::Instant::now() + Duration::from_secs(1);

    // Stop immediately after the one-page deletion, before its refill age.
    assert_eq!(r.checkpoint_pages_on_shutdown(deadline(), 27).await, 27);
    let ages = replay();
    assert_eq!(ages.len(), PAGES as usize - 1);
    assert!(!ages.contains_key(&2));
    assert!(ages.values().all(|&age| age == 10_000));
    assert!(block.dirty().is_some());

    assert!(
        r.checkpoint_pages_on_shutdown(deadline(), FRAME_BYTES)
            .await
            > 0
    );
    let ages = replay();
    assert_eq!(ages.len(), PAGES as usize);
    assert_eq!(ages[&2], 20_000);
    assert_eq!(std::fs::read(shard_dir.join(FILE_NAME)).unwrap(), base);
    assert!(block.dirty().is_none());
}

#[tokio::test]
async fn checkpoint_repeated_same_shard_deletions_keep_snapshot_progress_and_refill_ages() {
    use super::page_maintenance::BEFORE_ACCESS_SNAPSHOT_PUBLISH;
    use crate::page_access_store::FAIL_CHECKPOINT;

    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 1000);
    let a = id();
    let shard = crate::page_lifecycle::disk_shard(&a);
    let b = checkpoint_block(shard);
    let paged = r.paged.as_ref().unwrap().clone();
    r.page_clock.set(10_000);
    for (block, page) in [(&a, 0), (&b, 0), (&b, 1)] {
        r.commit_fetched_page(
            block,
            PageIndex(page),
            block.block_size.into(),
            Bytes::from_static(&[8; 16]),
        )
        .await
        .unwrap();
    }
    r.checkpoint_access_times().await;
    for age in [20_000, 30_000, 40_000] {
        r.page_clock.set(age);
        r.page_lifecycle
            .block(&a)
            .acquire(PageIndex(0))
            .unwrap()
            .record_access_and_release(Some(age));
        r.page_lifecycle.begin_checkpoint_snapshot(shard);
        let (index, paged, victim) = (r.index.clone(), paged.clone(), b.clone());
        BEFORE_ACCESS_SNAPSHOT_PUBLISH.with(|probe| {
            probe.replace(Some(Box::new(move || {
                paged.evict_page(&victim, PageIndex(1)).unwrap();
                assert!(index.clear_page(&victim, PageIndex(1)));
            })))
        });
        let saved = r.checkpoint_access_times().await;
        assert_eq!((saved.blocks, saved.failures), (2, 0));
        assert!(saved.bytes > 0);
        let pending = r.page_lifecycle.checkpoint_backlog();
        assert_eq!(
            (
                pending.dirty_blocks,
                pending.pending_deletions,
                pending.pending_rebuilds
            ),
            (0, 1, 0)
        );
        r.commit_fetched_page(
            &b,
            PageIndex(1),
            b.block_size.into(),
            Bytes::from_static(&[9; 16]),
        )
        .await
        .unwrap();
        if age == 30_000 {
            // A failed compaction retains the rebuild and its structural lag.
            r.page_lifecycle.begin_checkpoint_snapshot(shard);
            FAIL_CHECKPOINT.with(|fault| fault.set(Some("rename")));
            assert_eq!(r.checkpoint_access_times().await.failures, 1);
            FAIL_CHECKPOINT.with(|fault| fault.set(None));
            assert_eq!(r.page_gc_metrics.pending_rebuilds.get(), 1.0);
            assert_eq!(r.page_gc_metrics.pending_deletions.get(), 1.0);
            assert!(r.page_gc_metrics.dirty_age.get() > 0.0);
            assert_eq!(r.checkpoint_access_times().await.failures, 0);
        }
    }
    assert!(
        r.checkpoint_pages_on_shutdown(tokio::time::Instant::now() + Duration::from_secs(1), 1024)
            .await
            > 0
    );
    drop(r);
    let reopened = runtime(root.path(), false, 0, 1000);
    assert_eq!(
        reopened.page_lifecycle.block(&a).last_access(0),
        Some(40_000)
    );
    assert_eq!(
        reopened.page_lifecycle.block(&b).last_access(0),
        Some(10_000)
    );
    assert_eq!(
        reopened.page_lifecycle.block(&b).last_access(1),
        Some(40_000)
    );
}

#[tokio::test]
async fn snapshot_refill_before_sampling_survives_a_tombstone_only_shutdown() {
    use super::page_maintenance::{BEFORE_ACCESS_SAMPLE, BEFORE_ACCESS_SNAPSHOT_PUBLISH};
    use crate::page_access_store::FAIL_CHECKPOINT;

    for fail_rename in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let r = runtime(root.path(), false, 0, 1000);
        let block = id();
        let shard = crate::page_lifecycle::disk_shard(&block);
        r.page_clock.set(10_000);
        r.serve_range(&request(0, 48)).await.unwrap();
        assert!(r.checkpoint_access_times().await.bytes > 0);

        let refill = |page, age| {
            let index = r.index.clone();
            let paged = r.paged.as_ref().unwrap().clone();
            let block = block.clone();
            let state = r.page_lifecycle.block(&block);
            Box::new(move || {
                let page = PageIndex(page);
                paged.evict_page(&block, page).unwrap();
                assert!(index.clear_page(&block, page));
                paged
                    .put_page(&block, page, Bytes::from_static(&[7; 16]))
                    .unwrap();
                state.register_fixture(page, Some(age), age, true);
            })
        };
        r.page_lifecycle.begin_checkpoint_snapshot(shard);
        BEFORE_ACCESS_SAMPLE.with(|probe| probe.replace(Some(refill(0, 20_000))));
        BEFORE_ACCESS_SNAPSHOT_PUBLISH.with(|probe| probe.replace(Some(refill(1, 30_000))));
        if fail_rename {
            FAIL_CHECKPOINT.with(|fault| fault.set(Some("rename")));
        }
        let saved = r.checkpoint_access_times().await;
        FAIL_CHECKPOINT.with(|fault| fault.set(None));
        assert_eq!(saved.failures, usize::from(fail_rename));

        let recovered_ages = || {
            // Reopen the persisted paged files with a fresh index and a
            // separate, empty whole-block catalog.
            let whole = tempfile::tempdir().unwrap();
            let paged = PagedBlockStore::open(root.path().join("paged"), 16).unwrap();
            let reopened = runtime_with_open_paged_store(whole.path(), paged, false, 0)
                .with_page_gc(PageGcConfig::default())
                .unwrap();
            let state = reopened.page_lifecycle.block(&block);
            std::array::from_fn::<_, 3, _>(|page| state.last_access(page as u32))
        };
        let pending = || r.page_lifecycle.checkpoint_backlog().pending_deletions;
        if fail_rename {
            assert_eq!(pending(), 2);
            assert_eq!(recovered_ages(), [Some(10_000); 3]);
            assert!(r.checkpoint_access_times().await.bytes > 0);
            assert_eq!(pending(), 0);
            assert_eq!(recovered_ages(), [Some(20_000), Some(30_000), Some(10_000)]);
            continue;
        }
        assert_eq!(recovered_ages(), [Some(20_000), Some(10_000), Some(10_000)]);
        let deadline = || tokio::time::Instant::now() + Duration::from_secs(1);
        assert_eq!(r.checkpoint_pages_on_shutdown(deadline(), 27).await, 27);
        assert_eq!(recovered_ages(), [Some(20_000), None, Some(10_000)]);
        assert_eq!(pending(), 0);
        assert!(r.checkpoint_pages_on_shutdown(deadline(), 1024).await > 0);
        assert_eq!(recovered_ages(), [Some(20_000), Some(30_000), Some(10_000)]);
    }
}

#[tokio::test]
async fn checkpoint_partial_removals_fence_only_the_deleted_pages() {
    use super::page_maintenance::{AFTER_ACCESS_FRAME_SYNC, BEFORE_ACCESS_SAMPLE};
    use crate::page_access_shard::{self, FILE_NAME};

    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    let block = id();
    let shard = crate::page_lifecycle::disk_shard(&block);
    let paged = r.paged.as_ref().unwrap().clone();
    r.page_clock.set(10_000);
    r.serve_range(&request(0, 48)).await.unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    let dir = paged.dir_for(&block);
    let shard_dir = dir.parent().unwrap();
    let base = std::fs::read(shard_dir.join(FILE_NAME)).unwrap();
    let state = r.page_lifecycle.block(&block);
    for page in [0, 2] {
        state
            .acquire(PageIndex(page))
            .unwrap()
            .record_access_and_release(Some(20_000));
    }
    let refill = |page, age| {
        let (index, paged, block, state) = (
            r.index.clone(),
            paged.clone(),
            block.clone(),
            r.page_lifecycle.block(&block),
        );
        Box::new(move || {
            paged.evict_page(&block, page).unwrap();
            assert!(index.clear_page(&block, page));
            paged
                .put_page(&block, page, Bytes::from_static(&[8; 16]))
                .unwrap();
            state.register_fixture(page, Some(age), age, true);
        })
    };
    BEFORE_ACCESS_SAMPLE.with(|probe| probe.replace(Some(refill(PageIndex(1), 21_000))));
    // The refill has the same age as the synced sample. It still needs to
    // follow the deletion on disk, even though the age comparison matches.
    AFTER_ACCESS_FRAME_SYNC.with(|probe| probe.replace(Some(refill(PageIndex(2), 20_000))));
    let saved = r.checkpoint_access_times().await;
    assert_eq!((saved.bytes, saved.blocks, saved.failures), (47, 1, 0));
    let address = page_access_shard::standalone(&block);
    let replay = || {
        page_access_shard::load(shard_dir, shard, 16, 30_000)
            .unwrap()
            .records[&address]
            .records
            .clone()
    };
    assert_eq!(replay(), [(0, 20_000), (1, 10_000), (2, 20_000)].into());
    let pending = r.page_lifecycle.checkpoint_backlog();
    assert_eq!((pending.dirty_blocks, pending.pending_deletions), (1, 2));

    let deadline = || tokio::time::Instant::now() + Duration::from_secs(1);
    assert_eq!(r.checkpoint_pages_on_shutdown(deadline(), 27).await, 27);
    assert_eq!(replay(), [(0, 20_000), (2, 20_000)].into());
    // One page delete and only the two fenced page ages. An unnecessary
    // rewrite of the sibling would add twelve bytes.
    assert_eq!(
        r.checkpoint_pages_on_shutdown(deadline(), 1024).await,
        27 + 47
    );
    assert_eq!(std::fs::read(shard_dir.join(FILE_NAME)).unwrap(), base);
    drop(r);
    let reopened = runtime(root.path(), false, 0, 100);
    let state = reopened.page_lifecycle.block(&block);
    assert_eq!(
        [
            state.last_access(0),
            state.last_access(1),
            state.last_access(2)
        ],
        [Some(20_000), Some(21_000), Some(20_000)]
    );
}

#[tokio::test]
async fn streamed_snapshot_replaces_earlier_batches_after_whole_address_reuse() {
    use super::page_maintenance::BEFORE_ACCESS_SAMPLE;
    use crate::page_access_shard;

    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    let id = BlockId {
        block_size: 6000 * 16,
        ..id()
    };
    let paged = r.paged.as_ref().unwrap().clone();
    let dir = paged.dir_for(&id);
    std::fs::create_dir_all(&dir).unwrap();
    let block = r.page_lifecycle.block(&id);
    for page in 0..6000 {
        block.register_fixture(PageIndex(page), Some(10_000), 10_000, true);
    }
    let (index, key, store) = (r.index.clone(), id.clone(), paged.clone());
    BEFORE_ACCESS_SAMPLE.with(|probe| {
        probe.replace(Some(Box::new(move || {
            BEFORE_ACCESS_SAMPLE.with(|probe| {
                probe.replace(Some(Box::new(move || {
                    index.remove(&key).unwrap();
                    let page = PageIndex(1);
                    store.write_sidecar(&key, key.block_size.into()).unwrap();
                    store
                        .put_page(&key, page, Bytes::from_static(&[9; 16]))
                        .unwrap();
                    block.register_fixture(page, Some(20_000), 20_000, true);
                })));
            });
        })));
    });
    let saved = r.checkpoint_access_times().await;
    assert_eq!((saved.blocks, saved.failures), (1, 0));
    assert_eq!(r.page_lifecycle.checkpoint_backlog().pending_deletions, 0);
    let replay = page_access_shard::load(
        dir.parent().unwrap(),
        crate::page_lifecycle::disk_shard(&id),
        16,
        30_000,
    )
    .unwrap();
    assert!(!replay.corrupt);
    assert_eq!(
        replay.records[&page_access_shard::standalone(&id)].records,
        [(1, 20_000)].into()
    );
    drop(r);
    let reopened = runtime(root.path(), false, 0, 100);
    let pages = reopened.page_lifecycle.block(&id);
    assert_eq!(
        (pages.last_access(0), pages.last_access(1)),
        (None, Some(20_000))
    );
}

#[tokio::test]
async fn repeated_whole_address_reuse_defers_only_that_address() {
    use super::page_maintenance::BEFORE_ACCESS_SAMPLE;
    use crate::page_access_shard::{self, Change, Preparation, FRAME_BYTES, TEMP_PREFIX};
    use crate::page_lifecycle::disk_shard;
    use std::cell::Cell;
    use std::rc::Rc;

    fn before_samples(sample: Rc<dyn Fn(usize)>, step: usize) {
        BEFORE_ACCESS_SAMPLE.with(|probe| {
            probe.replace(Some(Box::new(move || {
                sample(step);
                if step < 6 {
                    before_samples(sample, step + 1);
                }
            })));
        });
    }

    const PAGES: u32 = 6000;
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    let mut wide_blocks = (0..)
        .map(|offset| BlockId {
            offset: offset * u64::from(PAGES * 16),
            block_size: PAGES * 16,
            ..id()
        })
        .filter(|block| disk_shard(block) == 0);
    let churning = wide_blocks.next().unwrap();
    let stable = wide_blocks.next().unwrap();
    let spacer = checkpoint_block(1);
    let reserved = checkpoint_block(2);
    let paged = r.paged.as_ref().unwrap();
    let seed_disk = |id: &BlockId| {
        paged.write_sidecar(id, id.block_size.into()).unwrap();
        paged
            .put_page(id, PageIndex(0), Bytes::from_static(&[8; 16]))
            .unwrap();
    };
    seed_disk(&churning);
    let churn = r.page_lifecycle.block(&churning);
    churn.register_fixture(PageIndex(0), Some(10_000), 10_000, true);
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    let shard_dir = paged.dir_for(&churning).parent().unwrap().to_path_buf();
    r.page_lifecycle.begin_checkpoint_snapshot(0);
    for page in 1..PAGES {
        churn.register_fixture(PageIndex(page), Some(10_000), 10_000, true);
    }
    // Put a wide stable neighbor between the churning slot and a reserved
    // slot. Its second batch lets us migrate the address after deferral.
    seed_disk(&stable);
    let stable_pages = r.page_lifecycle.block(&stable);
    for page in 0..PAGES {
        stable_pages.register_fixture(PageIndex(page), Some(30_000), 30_000, true);
    }
    r.page_lifecycle
        .block(&reserved)
        .register_fixture(PageIndex(0), None, 10_000, false);
    let original_slot = r.page_lifecycle.recovery_slots()[0][0];
    let reserved_slot = r.page_lifecycle.recovery_slots()[2][0];
    let address = page_access_shard::standalone(&churning);

    let samples = Rc::new(Cell::new(0));
    let temp_bytes = Rc::new(Cell::new(0));
    let (index, life, key, dir) = (
        r.index.clone(),
        r.page_lifecycle.clone(),
        churning.clone(),
        shard_dir.clone(),
    );
    let (sample_count, largest_temp) = (samples.clone(), temp_bytes.clone());
    before_samples(
        Rc::new(move |step| {
            sample_count.set(sample_count.get() + 1);
            let size = std::fs::read_dir(&dir)
                .unwrap()
                .map(|entry| entry.unwrap())
                .filter(|entry| entry.file_name().to_string_lossy().starts_with(TEMP_PREFIX))
                .map(|entry| entry.metadata().unwrap().len())
                .sum();
            largest_temp.set(largest_temp.get().max(size));
            if (1..=2).contains(&step) {
                index.remove(&key).unwrap();
                let age = 20_000 + step as u64;
                for page in 1..PAGES {
                    churn.register_fixture(PageIndex(page), Some(age), age, true);
                }
                assert_eq!(life.recovery_address(original_slot), Some(address));
            } else if step == 3 {
                index.remove(&key).unwrap();
                life.block(&spacer)
                    .register_fixture(PageIndex(0), None, 10_000, false);
                index.remove(&reserved).unwrap();
                churn.register_fixture(PageIndex(0), None, 40_000, false);
                churn.register_fixture(PageIndex(1), Some(40_000), 40_000, true);
                assert_eq!(life.recovery_address(reserved_slot), Some(address));
            }
        }),
        0,
    );
    let snapshot = r.checkpoint_next_shard().await;
    BEFORE_ACCESS_SAMPLE.with(|probe| probe.take());
    assert_eq!((snapshot.blocks, snapshot.failures), (1, 0));
    assert_eq!(samples.get(), 4);
    assert!((FRAME_BYTES as u64..=(3 * FRAME_BYTES + 20) as u64).contains(&temp_bytes.get()));
    assert!(snapshot.bytes <= (4 * FRAME_BYTES) as u64);
    let cut = r
        .page_lifecycle
        .checkpoint_cut(0, Preparation::Wait)
        .unwrap();
    assert!(!cut.snapshot_required);
    let pending = r
        .page_lifecycle
        .checkpoint_tombstones(0, cut.membership, 4, Preparation::Wait)
        .unwrap();
    assert_eq!(pending.len(), 1);
    let (revision, removal) = pending[0];
    assert_eq!(
        (revision, removal.address, removal.page),
        (3, address, None)
    );
    let live_churn = r.page_lifecycle.block(&churning);
    assert!(live_churn.dirty().is_some());
    assert_eq!(live_churn.last_access(1), Some(40_000));

    paged
        .put_page(&churning, PageIndex(1), Bytes::from_static(&[9; 16]))
        .unwrap();
    // The writer needs to stay live for the retry. Reopen its paged store
    // with an independent whole-store lease.
    let readback_root = tempfile::tempdir().unwrap();
    let reopened = runtime_with_open_paged_store(
        readback_root.path(),
        PagedBlockStore::open(paged.root().to_owned(), 16).unwrap(),
        false,
        0,
    )
    .with_page_gc(r.page_gc_config.clone())
    .unwrap();
    assert_eq!(
        reopened.page_lifecycle.block(&stable).last_access(0),
        Some(30_000)
    );
    let ages = reopened.page_lifecycle.block(&churning);
    assert!(ages.acquire(PageIndex(0)).is_some());
    assert_eq!((ages.last_access(0), ages.last_access(1)), (None, None));
    drop(reopened);

    let replay_churn = || {
        let mut events = Vec::new();
        page_access_shard::recover(&shard_dir, 0, 16, 50_000, |id, change| {
            if id == address {
                match change {
                    Change::Replace([]) => events.push(None),
                    Change::Merge(pages) => events.extend(pages.iter().copied().map(Some)),
                    _ => panic!("unexpected change for the churning address"),
                }
            }
        })
        .unwrap()
        .unwrap();
        events
    };
    let before = replay_churn();
    assert!(before.iter().any(Option::is_some));
    assert_eq!(before.last(), Some(&None));
    assert_eq!(before.iter().filter(|event| event.is_none()).count(), 2);
    let retry = r.checkpoint_access_times().await;
    assert_eq!((retry.bytes, retry.failures), (58, 0));
    assert_eq!(&replay_churn()[before.len()..], &[None, Some((1, 40_000))]);
    drop(r);
    let reopened = runtime(root.path(), false, 0, 100);
    let state = reopened.page_lifecycle.block(&churning);
    assert!(state.acquire(PageIndex(0)).is_some());
    assert_eq!(
        (state.last_access(0), state.last_access(1)),
        (None, Some(40_000))
    );
}

#[tokio::test]
async fn standalone_replay_resets_only_restored_rows_and_keeps_the_verified_prefix() {
    use crate::page_access_shard::{self, Flush, Writer, LOG_NAME};
    use std::io::Write;

    const RETIRED: usize = 1024;
    const WIDE: u32 = 1024;
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    let block = BlockId {
        block_size: WIDE * 16,
        ..id()
    };
    r.page_clock.set(10_000);
    r.commit_fetched_page(
        &block,
        PageIndex(0),
        block.block_size.into(),
        Bytes::from_static(&[8; 16]),
    )
    .await
    .unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    let dir = r.paged.as_ref().unwrap().dir_for(&block);
    let shard_dir = dir.parent().unwrap();
    let shard = crate::page_lifecycle::disk_shard(&block);
    let gate = r.page_lifecycle.checkpoint_gate(shard);
    let mut state = gate.lock().await;
    let addr = page_access_shard::standalone(&block);
    let mut writer = Writer::open(
        shard_dir,
        16,
        &mut state,
        false,
        &Flush::Periodic(None),
        None,
        r.background_io_slots(),
    )
    .await
    .unwrap()
    .unwrap();
    for _ in 0..RETIRED {
        writer
            .push_ages(addr, &[(0, 11_000), (1, u64::MAX)])
            .await
            .unwrap();
        writer.push_tombstone(addr, None).await.unwrap();
    }
    writer
        .push_ages(addr, &[(3, 20_000), (6, u64::MAX)])
        .await
        .unwrap();
    writer.push_tombstone(addr, Some(6)).await.unwrap();
    writer
        .finish(&mut state, std::future::ready(Ok(())))
        .await
        .unwrap();
    drop(writer);
    drop(state);
    drop(r);
    // Startup sees a wide final incarnation of this standalone address.
    for page in 1..WIDE {
        std::fs::write(dir.join(format!("{page}.page")), [8; 16]).unwrap();
    }
    let log = shard_dir.join(LOG_NAME);
    for torn in [false, true] {
        if torn {
            std::fs::OpenOptions::new()
                .append(true)
                .open(&log)
                .unwrap()
                .write_all(b"x")
                .unwrap();
        }
        let reopened = runtime(root.path(), false, 0, 100);
        let pages = reopened.page_lifecycle.block(&block);
        for page in 0..WIDE {
            assert_eq!(pages.last_access(page), (page == 3).then_some(20_000));
        }
        assert_eq!(reopened.page_gc_metrics.future.get(), RETIRED as u64 + 1);
        assert_eq!(
            reopened
                .page_lifecycle
                .replay_row_lookups
                .load(Ordering::Relaxed),
            1 + RETIRED * 3 + 2
        );
        assert_eq!(
            reopened
                .page_lifecycle
                .checkpoint_backlog()
                .pending_rebuilds,
            usize::from(torn)
        );
    }
}

#[tokio::test]
async fn standalone_checkpoint_grants_each_snapshot_and_delta_byte_once() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    assert!(r.background_budget.is_none());
    r.page_clock.set(10_000);
    r.serve_range(&request(0, 16)).await.unwrap();
    let base = r.checkpoint_access_times().await;
    let budget = r.fallback_access_budget.get().unwrap();
    assert!(base.bytes > 0);
    assert_eq!(budget.charged_bytes(), base.bytes);
    r.page_clock.set(20_000);
    r.serve_range(&request(0, 16)).await.unwrap();
    let delta = r.checkpoint_access_times().await;
    assert!(delta.bytes > 0);
    assert_eq!(budget.charged_bytes(), base.bytes + delta.bytes);
}

#[test]
fn scheduled_access_checkpoint_discards_queued_preparation_on_stop() {
    use super::page_maintenance::{BEFORE_ACCESS_INVENTORY, BEFORE_ACCESS_SAMPLE};
    use crate::background::BackgroundScheduler;
    use std::sync::mpsc;

    #[derive(Clone, Copy, Debug)]
    enum Preparation {
        Cut,
        Inventory,
        Sample,
    }

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    for stage in [
        Preparation::Cut,
        Preparation::Inventory,
        Preparation::Sample,
    ] {
        rt.block_on(async {
            let root = tempfile::tempdir().unwrap();
            let worker = Arc::new(runtime(root.path(), false, 0, 100));
            let block = checkpoint_block(0);
            worker
                .commit_fetched_page(&block, PageIndex(0), 4096, Bytes::from_static(&[3; 16]))
                .await
                .unwrap();
            let (release, hold) = mpsc::channel();
            let (entered, entered_rx) = tokio::sync::oneshot::channel();
            let occupy_pool = move || {
                let (ready, started) = mpsc::channel();
                tokio::task::spawn_blocking(move || {
                    ready.send(()).unwrap();
                    let _ = hold.recv_timeout(Duration::from_secs(5));
                });
                started.recv_timeout(Duration::from_secs(2)).unwrap();
                entered.send(()).unwrap();
            };
            match stage {
                Preparation::Cut => occupy_pool(),
                Preparation::Inventory => BEFORE_ACCESS_INVENTORY.with(|probe| {
                    probe.replace(Some(Box::new(occupy_pool)));
                }),
                Preparation::Sample => BEFORE_ACCESS_SAMPLE.with(|probe| {
                    probe.replace(Some(Box::new(occupy_pool)));
                }),
            }
            let mut scheduler = BackgroundScheduler::new(1);
            let stop = scheduler.stop_signal();
            let runtime = worker.clone();
            scheduler.register(
                "test_access_checkpoint",
                Duration::from_secs(60),
                move || {
                    let runtime = runtime.clone();
                    let stop = stop.clone();
                    async move { runtime.checkpoint_periodic(&stop).await }
                },
            );
            let handle = scheduler.start();
            tokio::time::timeout(Duration::from_secs(2), entered_rx)
                .await
                .unwrap()
                .unwrap();
            if matches!(stage, Preparation::Cut) {
                // Cut has no probe. Taking the shard gate and queueing the
                // cut happen in one turn of this current-thread runtime.
                let gate = worker.page_lifecycle.checkpoint_gate(0);
                tokio::time::timeout(Duration::from_secs(2), async {
                    while gate.try_lock().is_ok() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
            }
            assert_eq!(worker.page_mutations.active_count(), 1, "{stage:?}");
            tokio::time::timeout(Duration::from_millis(500), handle.shutdown())
                .await
                .expect("scheduler failed to drain with checkpoint preparation queued");
            assert_eq!(worker.page_mutations.active_count(), 0, "{stage:?}");
            release.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(2), tokio::task::spawn_blocking(|| {}))
                .await
                .unwrap()
                .unwrap();
            assert!(worker.page_lifecycle.block(&block).dirty().is_some());
            assert_eq!(worker.checkpoint_access_times().await.blocks, 1);
        });
    }
}
