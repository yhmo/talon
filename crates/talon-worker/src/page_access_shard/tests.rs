use super::*;
use std::io::Write;

const SHARD: usize = 7;
const SIZE: u32 = 16;

type Group<'a> = (Address, bool, &'a [(u32, u64)]);

fn address(seq: u64) -> Address {
    Address::Catalog(DiskId::from_raw(((SHARD as u64) << 56) | seq).unwrap())
}

async fn write(
    dir: &Path,
    state: &mut JournalState,
    full: bool,
    groups: &[Group<'_>],
) -> anyhow::Result<()> {
    let slots = Arc::new(Semaphore::new(1));
    let mut writer = Writer::open(dir, SIZE, state, full, &Flush::Periodic(None), None, &slots)
        .await?
        .expect("test shard directory exists");
    let result = async {
        for &(address, replace, pages) in groups {
            if replace {
                writer.push_tombstone(address, None).await?;
            }
            writer.push_ages(address, pages).await?;
        }
        writer.finish(state, std::future::ready(Ok(()))).await
    }
    .await;
    writer.record_progress(state);
    result
}

#[tokio::test]
async fn sealed_snapshot_can_replace_a_previously_sampled_address() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = JournalState::default();
    write(
        dir.path(),
        &mut state,
        true,
        &[
            (address(1), false, &[(0, 10), (1, 10)]),
            (address(2), false, &[(0, 15)]),
            (address(1), true, &[(0, 20)]),
        ],
    )
    .await
    .unwrap();
    let saved = load(dir.path(), SHARD, SIZE, 20).unwrap();
    assert!(!saved.corrupt);
    assert_eq!(saved.records[&address(1)].records, [(0, 20)].into());
    assert_eq!(saved.records[&address(2)].records, [(0, 15)].into());
}

#[test]
fn full_writer_open_cancels_queued_creation_and_joins_started_creation() {
    use std::{sync::mpsc, time::Duration};

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    for queued in [true, false] {
        rt.block_on(async {
            let root = tempfile::tempdir().unwrap();
            let dir = root.path().to_owned();
            let slots = Arc::new(Semaphore::new(1));
            let (stop, stopped) = watch::channel(false);
            let (ready, entered) = tokio::sync::oneshot::channel();
            let (release, hold) = mpsc::channel();
            let pause = move || {
                ready.send(()).unwrap();
                hold.recv_timeout(Duration::from_secs(5)).unwrap();
            };
            let mut blocker = None;
            let mut entered = Some(entered);
            if queued {
                blocker = Some(tokio::task::spawn_blocking(pause));
                entered.take().unwrap().await.unwrap();
            } else {
                AFTER_TEMP_CREATE.with(|probe| probe.replace(Some(Box::new(pause))));
            }
            let writer_slots = slots.clone();
            let mut open = tokio::spawn(async move {
                let mut state = JournalState::default();
                Writer::open(
                    &dir,
                    SIZE,
                    &mut state,
                    true,
                    &Flush::Periodic(Some(stopped)),
                    None,
                    &writer_slots,
                )
                .await
                .map(|_| ())
            });
            if let Some(entered) = entered {
                tokio::time::timeout(Duration::from_secs(2), entered)
                    .await
                    .unwrap()
                    .unwrap();
            } else {
                // The permit is acquired before Writer::open queues its work.
                tokio::time::timeout(Duration::from_secs(2), async {
                    while slots.available_permits() != 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
            }
            assert_eq!(slots.available_permits(), 0);
            assert_eq!(
                root.path().read_dir().unwrap().count(),
                usize::from(!queued)
            );

            stop.send(true).unwrap();
            let result = if queued {
                let result = tokio::time::timeout(Duration::from_millis(500), &mut open)
                    .await
                    .expect("queued open must stop while the pool is held");
                assert_eq!(slots.available_permits(), 1);
                assert_eq!(root.path().read_dir().unwrap().count(), 0);
                release.send(()).unwrap();
                blocker.unwrap().await.unwrap();
                // Drain the blocking queue before checking for late creation.
                tokio::task::spawn_blocking(|| {}).await.unwrap();
                result
            } else {
                assert!(tokio::time::timeout(Duration::from_millis(30), &mut open)
                    .await
                    .is_err());
                assert_eq!(slots.available_permits(), 0);
                release.send(()).unwrap();
                open.await
            };
            let error = result.unwrap().unwrap_err();
            assert_eq!(
                error.downcast_ref::<io::Error>().unwrap().kind(),
                io::ErrorKind::Interrupted
            );
            assert_eq!(slots.available_permits(), 1);
            assert_eq!(
                root.path().read_dir().unwrap().count(),
                usize::from(!queued),
                "only a started open can leave an orphan"
            );
        });
    }
}

#[test]
fn append_preparation_discards_queued_directory_sync_and_joins_started_sync() {
    use std::{sync::mpsc, time::Duration};

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    for initialize_log in [false, true] {
        for queued in [false, true] {
            rt.block_on(async {
                let root = tempfile::tempdir().unwrap();
                let dir = root.path().to_owned();
                let mut state = JournalState::default();
                write(&dir, &mut state, true, &[]).await.unwrap();
                if initialize_log {
                    std::fs::remove_file(dir.join(LOG_NAME)).unwrap();
                }
                let state = load(&dir, SHARD, SIZE, 100).unwrap().journal;
                let slots = Arc::new(Semaphore::new(1));
                let (stop, stopped) = watch::channel(false);
                let (sync_started, entered) = tokio::sync::oneshot::channel();
                let (release, hold) = mpsc::channel();
                let blocker = if queued {
                    let (ready, held) = tokio::sync::oneshot::channel();
                    let task = tokio::task::spawn_blocking(move || {
                        ready.send(()).unwrap();
                        hold.recv_timeout(Duration::from_secs(5)).unwrap();
                    });
                    held.await.unwrap();
                    BEFORE_DIRECTORY_SYNC.with(|probe| {
                        probe.replace(Some(Box::new(|| sync_started.send(()).unwrap())));
                    });
                    Some(task)
                } else {
                    BEFORE_DIRECTORY_SYNC.with(|probe| {
                        probe.replace(Some(Box::new(move || {
                            sync_started.send(()).unwrap();
                            hold.recv_timeout(Duration::from_secs(5)).unwrap();
                        })));
                    });
                    None
                };
                let writer_slots = slots.clone();
                let writer_dir = dir.clone();
                let mut open = tokio::spawn(async move {
                    let mut state = state;
                    let mode = Flush::Periodic(Some(stopped));
                    let result = Writer::open(
                        &writer_dir,
                        SIZE,
                        &mut state,
                        false,
                        &mode,
                        None,
                        &writer_slots,
                    )
                    .await
                    .and_then(|_| mode.check().map_err(Into::into));
                    (state, result)
                });
                tokio::time::timeout(Duration::from_secs(2), async {
                    while slots.available_permits() != 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                let mut entered = Some(entered);
                if !queued {
                    entered.take().unwrap().await.unwrap();
                }
                stop.send(true).unwrap();
                let (next, result) = if let Some(blocker) = blocker {
                    let result = tokio::time::timeout(Duration::from_millis(500), &mut open)
                        .await
                        .expect("stop retained queued append preparation")
                        .unwrap();
                    assert_eq!(slots.available_permits(), 1);
                    release.send(()).unwrap();
                    blocker.await.unwrap();
                    tokio::task::spawn_blocking(|| {}).await.unwrap();
                    assert!(
                        entered.unwrap().await.is_err(),
                        "queued sync ran after stop"
                    );
                    result
                } else {
                    assert!(tokio::time::timeout(Duration::from_millis(30), &mut open)
                        .await
                        .is_err());
                    assert!(slots.try_acquire().is_err(), "started sync lost its permit");
                    release.send(()).unwrap();
                    open.await.unwrap()
                };
                assert_eq!(
                    result
                        .unwrap_err()
                        .downcast_ref::<io::Error>()
                        .unwrap()
                        .kind(),
                    io::ErrorKind::Interrupted
                );
                assert_eq!(slots.available_permits(), 1);
                assert_eq!(next.recovered_log_needs_sync, queued && !initialize_log);
                assert_eq!(
                    next.log_bytes,
                    if initialize_log { 0 } else { HEADER as u64 }
                );
                assert_eq!(dir.join(LOG_NAME).exists(), !initialize_log);
            });
        }
    }
}

#[tokio::test]
async fn writer_probes_the_directory_only_after_slot_admission() {
    use std::time::Duration;
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("absent");
    for (full, log_bytes) in [(true, 0), (false, 0), (false, HEADER as u64)] {
        let budget = BackgroundBudget::new(&talon_core::WorkerConfig {
            background_io_concurrency: 1,
            background_io_max_mb_per_sec: 1,
            ..Default::default()
        });
        let slots = budget.io_slots();
        let held = slots.try_acquire().unwrap();
        let mode = Flush::shutdown(Instant::now() + Duration::from_secs(2), HEADER);
        let mut state = JournalState {
            generation: 1,
            log_bytes,
            full: false,
            ..Default::default()
        };
        let (started, mut probe) = tokio::sync::oneshot::channel();
        BEFORE_DIRECTORY_PROBE.with(|hook| {
            hook.replace(Some(Box::new(|| started.send(()).unwrap())));
        });
        let open = Writer::open(&dir, SIZE, &mut state, full, &mode, Some(&budget), slots);
        tokio::pin!(open);
        assert!(tokio::time::timeout(Duration::from_millis(20), &mut open)
            .await
            .is_err());
        assert_eq!(
            probe.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        );
        assert_eq!(mode.byte_limit(), HEADER);
        assert_eq!(budget.charged_bytes(), 0);
        drop(held);
        assert!(open.await.unwrap().is_none());
        probe.await.unwrap();
        assert_eq!(mode.byte_limit(), HEADER);
        assert_eq!(budget.charged_bytes(), 0);
        assert!(!dir.exists());
    }
}

#[tokio::test]
async fn new_log_charges_only_after_preparation_and_allowance_check() {
    use crate::page_access_store::FAIL_CHECKPOINT;
    use std::time::Duration;

    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let budget = BackgroundBudget::new(&talon_core::WorkerConfig {
        background_io_concurrency: 1,
        background_io_max_mb_per_sec: 1,
        ..Default::default()
    });
    let mut state = JournalState {
        generation: 1,
        full: false,
        ..Default::default()
    };
    for bytes in 1..=HEADER {
        let mode = Flush::shutdown(Instant::now() + Duration::from_secs(2), bytes);
        let fault = (bytes == HEADER).then_some("before_log_directory_sync");
        FAIL_CHECKPOINT.with(|checkpoint| checkpoint.set(fault));
        let result = Writer::open(
            dir,
            SIZE,
            &mut state,
            false,
            &mode,
            Some(&budget),
            budget.io_slots(),
        )
        .await;
        FAIL_CHECKPOINT.with(|checkpoint| checkpoint.set(None));
        let error = result.err().expect("no header is admitted");
        let kind = error.downcast_ref::<io::Error>().unwrap().kind();
        assert_eq!(
            kind,
            if fault.is_some() {
                io::ErrorKind::Other
            } else {
                io::ErrorKind::Interrupted
            }
        );
        assert_eq!(mode.byte_limit(), bytes);
        assert_eq!(budget.charged_bytes(), 0);
        assert_eq!(budget.available_io(), 1);
        assert_eq!(state.log_bytes, 0);
        assert!(!dir.join(LOG_NAME).exists());
    }

    let mode = Flush::shutdown(Instant::now() + Duration::from_secs(2), HEADER);
    let writer = Writer::open(
        dir,
        SIZE,
        &mut state,
        false,
        &mode,
        Some(&budget),
        budget.io_slots(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(writer.written(), HEADER);
    assert!(!writer.made_progress());
    assert_eq!(mode.byte_limit(), 0);
    assert_eq!(budget.charged_bytes(), HEADER as u64);
    assert_eq!(budget.available_io(), 1);
    assert_eq!(state.log_bytes, HEADER as u64);
    assert_eq!(
        std::fs::read(dir.join(LOG_NAME)).unwrap(),
        header(LOG_MAGIC, SIZE, 1)
    );
}

#[tokio::test]
async fn snapshot_and_delta_fit_frames_and_replay_by_disk_incarnation() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let mut state = JournalState::default();
    let pages: Vec<_> = (0..8192).map(|page| (page, 100)).collect();
    write(dir, &mut state, true, &[(address(1), true, &pages)])
        .await
        .unwrap();
    assert!(state.snapshot_bytes < pages.len() as u64 * 12 + 128);
    let base = std::fs::read(dir.join(FILE_NAME)).unwrap();
    write(
        dir,
        &mut state,
        false,
        &[
            (address(1), false, &[(1, 130), (2, 300)]),
            (address(2), true, &[(0, 150)]),
        ],
    )
    .await
    .unwrap();
    let replay = || load(dir, SHARD, SIZE, 200).unwrap();
    let r = replay();
    assert!(!r.journal.full);
    assert_eq!(r.records[&address(1)].records[&1], 130);
    assert!(!r.records[&address(1)].records.contains_key(&2));
    assert_eq!(r.records[&address(2)].records[&0], 150);
    write(dir, &mut state, false, &[(address(1), true, &[])])
        .await
        .unwrap();
    assert!(!replay().records.contains_key(&address(1)));
    assert_eq!(std::fs::read(dir.join(FILE_NAME)).unwrap(), base);
    assert!(load(dir, (SHARD + 1) % 256, SIZE, 200).unwrap().corrupt);
    assert!(load(dir, SHARD, SIZE * 2, 200).unwrap().corrupt);
}

#[tokio::test]
async fn append_sync_failure_restores_prior_end_and_repair_keeps_valid_prefix() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let mut state = JournalState::default();
    let id = address(1);
    write(dir, &mut state, true, &[(id, true, &[(0, 100)])])
        .await
        .unwrap();
    write(dir, &mut state, false, &[(id, false, &[(0, 110)])])
        .await
        .unwrap();
    let log = dir.join(LOG_NAME);
    let prefix = std::fs::read(&log).unwrap();
    crate::page_access_store::FAIL_CHECKPOINT.with(|fault| fault.set(Some("file_sync")));
    let failed = write(dir, &mut state, false, &[(id, false, &[(0, 120)])]).await;
    crate::page_access_store::FAIL_CHECKPOINT.with(|fault| fault.set(None));
    assert!(failed.is_err());
    assert_eq!(std::fs::read(&log).unwrap(), prefix);
    assert_eq!(state.log_bytes, prefix.len() as u64);
    write(dir, &mut state, false, &[(id, false, &[(0, 130)])])
        .await
        .unwrap();
    let complete = std::fs::read(&log).unwrap();
    for end in prefix.len() + 1..complete.len() {
        std::fs::write(&log, &complete[..end]).unwrap();
        let r = load(dir, SHARD, SIZE, 200).unwrap();
        assert_eq!(r.records[&id].records[&0], 110, "torn at {end}");
        assert!(r.journal.full);
    }
    let mut damaged = complete;
    *damaged.last_mut().unwrap() ^= 1;
    std::fs::write(&log, &damaged).unwrap();
    let r = load(dir, SHARD, SIZE, 200).unwrap();
    assert_eq!(r.records[&id].records[&0], 110);
    assert!(r.journal.full);
}

#[tokio::test]
async fn snapshot_rename_never_matches_a_surviving_log() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let log = dir.join(LOG_NAME);
    let mut state = JournalState::default();
    let id = address(1);
    write(dir, &mut state, true, &[(id, true, &[(0, 100)])])
        .await
        .unwrap();
    write(dir, &mut state, false, &[(id, false, &[(0, 110)])])
        .await
        .unwrap();
    let mut stale = std::fs::read(&log).unwrap();
    let would_collide = state.generation + 1;
    stale[8..16].copy_from_slice(&would_collide.to_le_bytes());
    std::fs::write(&log, &stale).unwrap();
    crate::page_access_store::FAIL_CHECKPOINT.with(|fault| fault.set(Some("directory_sync")));
    let failed = write(dir, &mut state, true, &[(id, true, &[(0, 150)])]).await;
    crate::page_access_store::FAIL_CHECKPOINT.with(|fault| fault.set(None));
    assert!(failed.is_err());
    let r = load(dir, SHARD, SIZE, 200).unwrap();
    assert_ne!(r.journal.generation, would_collide);
    assert_eq!(r.journal.log_bytes, 0);
    assert_eq!(r.records[&id].records[&0], 150);
    assert_eq!(next_generation(&log, 0).unwrap(), would_collide + 1);
    assert_eq!(std::fs::read(&log).unwrap(), stale);
}

#[tokio::test]
async fn recovered_snapshot_syncs_directory_before_replacing_the_old_log() {
    use crate::page_access_store::FAIL_CHECKPOINT;

    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let log = dir.join(LOG_NAME);
    let mut state = JournalState::default();
    let id = address(1);
    write(dir, &mut state, true, &[(id, false, &[(0, 100)])])
        .await
        .unwrap();
    write(dir, &mut state, false, &[(id, false, &[(0, 110)])])
        .await
        .unwrap();
    let old_log = std::fs::read(&log).unwrap();
    let old_generation = state.generation;

    FAIL_CHECKPOINT.with(|fault| fault.set(Some("directory_sync")));
    let result = write(dir, &mut state, true, &[(id, false, &[(0, 150)])]).await;
    FAIL_CHECKPOINT.with(|fault| fault.set(None));
    assert!(result.is_err());
    assert_eq!(state.generation, old_generation);

    // A process restart sees the new snapshot rename but the old log.
    let replay = || load(dir, SHARD, SIZE, 200).unwrap();
    let reopened = replay();
    assert_eq!(reopened.journal.log_bytes, 0);
    assert!(!reopened.journal.full);
    assert_eq!(reopened.records[&id].records[&0], 150);
    let new_generation = reopened.journal.generation;
    let mut state = reopened.journal;

    FAIL_CHECKPOINT.with(|fault| fault.set(Some("before_log_directory_sync")));
    let result = write(dir, &mut state, false, &[(id, false, &[(0, 170)])]).await;
    FAIL_CHECKPOINT.with(|fault| fault.set(None));
    assert!(result.is_err());
    assert_eq!(std::fs::read(&log).unwrap(), old_log);
    assert_eq!(state.log_bytes, 0);

    FAIL_CHECKPOINT.with(|fault| fault.set(Some("after_log_rename")));
    let result = write(dir, &mut state, false, &[(id, false, &[(0, 170)])]).await;
    FAIL_CHECKPOINT.with(|fault| fault.set(None));
    assert!(result.is_err());
    assert_eq!(
        std::fs::read(&log).unwrap(),
        header(LOG_MAGIC, SIZE, new_generation)
    );
    assert_eq!(replay().records[&id].records[&0], 150);
    // Simulate the old log surviving the second power loss. The snapshot
    // directory sync already made the new base durable.
    std::fs::write(&log, old_log).unwrap();
    let mut state = replay().journal;
    write(dir, &mut state, false, &[(id, false, &[(0, 170)])])
        .await
        .unwrap();
    assert_eq!(replay().records[&id].records[&0], 170);
}

#[test]
fn recovery_keeps_io_errors_distinct_from_invalid_format() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let snapshot = dir.join(FILE_NAME);
    std::fs::create_dir(&snapshot).unwrap();
    assert!(recover(dir, SHARD, SIZE, 200, |_, _| {}).is_err());
    std::fs::remove_dir(&snapshot).unwrap();
    File::create(&snapshot)
        .unwrap()
        .write_all(b"TLNSHR02")
        .unwrap();
    assert!(load(dir, SHARD, SIZE, 200).unwrap().corrupt);
}

#[tokio::test]
async fn snapshot_streams_through_the_former_shard_size_limit() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let mut state = JournalState::default();
    let slots = Arc::new(Semaphore::new(1));
    let mut writer = Writer::open(
        dir,
        SIZE,
        &mut state,
        true,
        &Flush::Periodic(None),
        None,
        &slots,
    )
    .await
    .unwrap()
    .unwrap();
    let pages: Vec<_> = (0..4096).map(|page| (page, 100)).collect();
    let blocks = (64 << 20) / (pages.len() * PAGE_BYTES) + 1;
    for seq in 1..=blocks {
        writer.push_ages(address(seq as u64), &pages).await.unwrap();
    }
    writer
        .finish(&mut state, std::future::ready(Ok(())))
        .await
        .unwrap();
    assert!(state.snapshot_bytes > 64 << 20);
    let mut restored = 0;
    let replayed = recover(dir, SHARD, SIZE, 200, |_, change| {
        if let Change::Merge(pages) = change {
            restored += pages.len();
        }
    })
    .unwrap()
    .unwrap();
    assert!(!replayed.corrupt);
    assert_eq!(restored, blocks * pages.len());
}
