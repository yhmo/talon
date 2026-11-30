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
    let mut writer =
        Writer::open(dir, SIZE, state, full, &Flush::Periodic(None), None, &slots).await?;
    let result = async {
        for &(address, replace, pages) in groups {
            if replace && !full {
                writer.push_tombstone(address, None).await?;
            }
            writer.push_ages(address, pages).await?;
        }
        writer.finish(state).await
    }
    .await;
    writer.record_progress(state);
    result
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
    .unwrap();
    let pages: Vec<_> = (0..4096).map(|page| (page, 100)).collect();
    let blocks = (64 << 20) / (pages.len() * PAGE_BYTES) + 1;
    for seq in 1..=blocks {
        writer.push_ages(address(seq as u64), &pages).await.unwrap();
    }
    writer.finish(&mut state).await.unwrap();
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
