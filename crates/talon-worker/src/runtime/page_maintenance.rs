//! Page mutations are owned worker tasks: cancellation never splits disk and index updates.
use super::*;
use crate::block_key::BlockKey;
use crate::index::PagedAccessRecovery;
use crate::page_access_shard::{
    self, Address, Flush, Preparation, Writer, GROUP_HEADER, MAX_REMOVAL_BYTES, PAGE_BYTES,
};
use crate::page_access_store::PageAccessStore;
use crate::page_gc::{CheckpointReport, GcReport};
use crate::page_lifecycle::{
    CheckpointInventory, CheckpointSample, GcCandidate, PageLifecycle, PagedMutation, ReplayedAges,
    SHARDS,
};
use talon_core::WorkerConfig;
#[cfg(test)]
pub(super) type FrameSyncProbe = Box<dyn FnOnce()>;

#[cfg(test)]
thread_local! {
    pub(super) static BEFORE_ACCESS_INVENTORY: std::cell::RefCell<Option<FrameSyncProbe>> =
        const { std::cell::RefCell::new(None) };
    pub(super) static BEFORE_ACCESS_SAMPLE: std::cell::RefCell<Option<FrameSyncProbe>> =
        const { std::cell::RefCell::new(None) };
    pub(super) static BEFORE_ACCESS_SNAPSHOT_PUBLISH: std::cell::RefCell<Option<FrameSyncProbe>> =
        const { std::cell::RefCell::new(None) };
    pub(super) static AFTER_ACCESS_DELTA_SAMPLE: std::cell::RefCell<Option<FrameSyncProbe>> =
        const { std::cell::RefCell::new(None) };
    pub(super) static AFTER_ACCESS_FRAME_SYNC: std::cell::RefCell<Option<FrameSyncProbe>> =
        const { std::cell::RefCell::new(None) };
    pub(super) static AFTER_ACCESS_TOMBSTONE_SYNC: std::cell::RefCell<Option<FrameSyncProbe>> =
        const { std::cell::RefCell::new(None) };
    pub(super) static AFTER_ACCESS_SNAPSHOT_PUBLISH: std::cell::RefCell<Option<FrameSyncProbe>> =
        const { std::cell::RefCell::new(None) };
}

#[derive(Default)]
pub(super) struct CheckpointCursor {
    shard: usize,
    inventory: Option<CheckpointInventory>,
}

#[derive(Default)]
struct CheckpointProgress {
    bytes: usize,
    saved: bool,
}

struct CheckpointScan {
    shard: usize,
    ceiling: usize,
    membership: u64,
    full: bool,
    slots: Vec<u32>,
    next_slot: usize,
    dirty_cursor: usize,
    dirty: std::vec::IntoIter<usize>,
    active: Option<CheckpointSample>,
}

struct CheckpointChunk {
    sample: CheckpointSample,
    records: std::ops::Range<usize>,
    replace: bool,
}

#[derive(Default)]
struct CheckpointFrame {
    chunks: Vec<CheckpointChunk>,
    pages: Vec<(u32, u64)>,
    summaries: Vec<CheckpointSample>,
    used: usize,
    blocks: usize,
}

impl CheckpointFrame {
    fn acknowledge(
        self,
        life: &PageLifecycle,
        membership: u64,
        flush: &Flush,
    ) -> std::io::Result<()> {
        let preparation = flush.preparation();
        for chunk in self.chunks {
            flush.check()?;
            chunk
                .sample
                .acknowledge(life, membership, &self.pages[chunk.records], preparation)?;
        }
        Ok(())
    }
}

const MIN_PAGE_GROUP: usize = GROUP_HEADER + PAGE_BYTES;

impl CheckpointScan {
    fn sample(
        &mut self,
        life: &PageLifecycle,
        flush: &Flush,
        capacity: usize,
    ) -> std::io::Result<(CheckpointFrame, bool)> {
        let mut frame = CheckpointFrame::default();
        let preparation = flush.preparation();
        let header = GROUP_HEADER + if self.full { GROUP_HEADER } else { 0 };
        while capacity.saturating_sub(frame.used) >= header + PAGE_BYTES {
            flush.check()?;
            let max_pages = (capacity - frame.used - header) / PAGE_BYTES;
            let (sample, pages) = if let Some(mut active) = self.active.take() {
                let Some(pages) =
                    active.read_next(life, self.full, self.membership, preparation, max_pages)?
                else {
                    continue;
                };
                (active, pages)
            } else {
                let Some(slot) = self.next(life, flush)? else {
                    return Ok((frame, true));
                };
                let Some((sample, pages)) = life.start_checkpoint_sample(
                    self.shard,
                    slot,
                    self.full,
                    self.membership,
                    preparation,
                    max_pages,
                )?
                else {
                    continue;
                };
                (sample, pages)
            };
            if sample.has_more() {
                self.active = Some(sample.clone());
            } else {
                frame.blocks += usize::from(sample.resident);
            }
            // Bound scans and acknowledgements per frame even for empty or
            // clean batches. Only known ages and tombstones reach the log.
            frame.used += GROUP_HEADER + pages.records().len().max(1) * PAGE_BYTES;
            if pages.replace {
                frame.used += GROUP_HEADER;
            }
            if pages.replace || !pages.records().is_empty() {
                let start = frame.pages.len();
                frame.pages.extend_from_slice(pages.records());
                frame.chunks.push(CheckpointChunk {
                    sample,
                    records: start..frame.pages.len(),
                    replace: pages.replace,
                });
            } else if !self.full && !sample.has_more() {
                frame.summaries.push(sample);
            }
        }
        Ok((frame, false))
    }

    fn next(&mut self, life: &PageLifecycle, flush: &Flush) -> std::io::Result<Option<usize>> {
        if let Some(&slot) = self.slots.get(self.next_slot) {
            self.next_slot += 1;
            return Ok(Some(slot as usize));
        }
        loop {
            flush.check()?;
            for slot in self.dirty.by_ref() {
                if self.slots.binary_search(&(slot as u32)).is_err() {
                    return Ok(Some(slot));
                }
            }
            if self.dirty_cursor >= self.ceiling {
                return Ok(None);
            }
            self.dirty = life
                .checkpoint_dirty_slots(
                    self.shard,
                    &mut self.dirty_cursor,
                    self.ceiling,
                    flush.preparation(),
                )?
                .into_iter();
        }
    }
}

impl WorkerRuntime {
    pub(super) fn background_io_slots(&self) -> &Arc<tokio::sync::Semaphore> {
        self.background_budget
            .as_ref()
            .map_or(&self.fallback_background_io, |budget| budget.io_slots())
    }

    pub(super) async fn acquire_background_io(
        &self,
        deadline: Option<Instant>,
    ) -> Option<tokio::sync::OwnedSemaphorePermit> {
        before_deadline(deadline, self.background_io_slots().clone().acquire_owned())
            .await
            .map(|permit| permit.expect("background I/O semaphore remains open"))
    }

    async fn background_delete(&self) {
        if let Some(budget) = &self.background_budget {
            budget.delete().await;
        }
    }

    /// Configure page idle collection and restore persisted ages before serving traffic.
    pub fn with_page_gc(self, config: PageGcConfig) -> anyhow::Result<Self> {
        self.with_recovered_page_gc(config, None)
    }

    pub(super) fn with_recovered_page_gc(
        mut self,
        config: PageGcConfig,
        recovered_pages: Option<PagedAccessRecovery>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            config.interval_ms > 0
                && config.checkpoint_interval_ms > 0
                && config.scan_batch_size > 0
                && config.delete_batch_size > 0
                && config.io_concurrency > 0,
            "invalid page GC budget"
        );
        anyhow::ensure!(
            config.io_concurrency <= tokio::sync::Semaphore::MAX_PERMITS,
            "page GC concurrency exceeds semaphore capacity"
        );
        for millis in [
            config.tti_ms,
            config.interval_ms,
            config.checkpoint_interval_ms,
        ] {
            anyhow::ensure!(
                Instant::now()
                    .checked_add(Duration::from_millis(millis))
                    .is_some(),
                "page GC duration overflows clock"
            );
        }
        let effective_tti = self
            .dynamic_settings
            .load()
            .as_ref()
            .and_then(|c| {
                c.settings_for(self.namespace.effective_name())
                    .page_tti_hours
            })
            .map(|hours| hours * 3_600_000)
            .unwrap_or(config.tti_ms);
        talon_core::config::validate_page_tti(
            effective_tti,
            self.paged.is_some() || self.small.is_some(),
            config.checkpoint_interval_ms,
        )?;
        if let Some(small) = self.small.as_ref() {
            small.enable_access_tracking()?;
        }
        if let Some(paged) = self.paged.as_ref() {
            self.restore_paged_access(paged, recovered_pages);
        }
        self.page_gc_metrics
            .tti_seconds
            .set(effective_tti as f64 / 1000.0);
        self.page_gc_metrics
            .checkpoint_interval
            .set(config.checkpoint_interval_ms as f64 / 1000.0);
        self.fallback_background_io = Arc::new(tokio::sync::Semaphore::new(config.io_concurrency));
        self.page_gc_config = config;
        Ok(self)
    }

    fn restore_paged_access(
        &self,
        paged: &PagedBlockStore,
        recovered_pages: Option<PagedAccessRecovery>,
    ) {
        // Checkpoints also provide ages for enabling TTI through live settings.
        self.page_lifecycle.enable_access_tracking();
        let now = self.page_clock.now();
        let slots = if recovered_pages.is_some() {
            std::array::from_fn(|_| Vec::new())
        } else {
            self.page_lifecycle.recovery_slots()
        };
        for (shard, slots) in slots.into_iter().enumerate() {
            let dir = paged.root().join(format!("{shard:02x}"));
            let catalog = recovered_pages.as_ref().map(|pages| &pages[shard]);
            let addresses: HashMap<_, _> = slots
                .iter()
                .filter_map(|&slot| Some((self.page_lifecycle.recovery_address(slot)?, slot)))
                .collect();
            let mut future = 0;
            let mut replayed = HashMap::<_, ReplayedAges>::new();
            let recovered = page_access_shard::recover(
                &dir,
                shard,
                paged.page_size(),
                now,
                |address, change| {
                    let slot = if let Some(catalog) = catalog {
                        let Address::Catalog(disk_id) = address else {
                            return;
                        };
                        let Some(block) = catalog.get(&disk_id) else {
                            return;
                        };
                        block.slot
                    } else {
                        let Some(&slot) = addresses.get(&address) else {
                            return;
                        };
                        slot
                    };
                    future += self.page_lifecycle.replay_access(
                        slot,
                        change,
                        now,
                        replayed.entry(slot).or_default(),
                    );
                },
            );
            let mut rewrite = replayed.values().any(ReplayedAges::has_invalid);
            let mut corrupt = false;
            let mut reset = false;
            let sidecars = recovered.as_ref().is_ok_and(Option::is_none) && !paged.journaled();
            let mut legacy = None;
            let mut journal = match recovered {
                Ok(Some(recovery)) => {
                    corrupt = recovery.corrupt;
                    reset = corrupt;
                    rewrite |= recovery.journal.full;
                    legacy = recovery.legacy;
                    recovery.journal
                }
                Ok(None) => {
                    rewrite |= !slots.is_empty() || catalog.is_some_and(|rows| !rows.is_empty());
                    Default::default()
                }
                Err(error) => {
                    tracing::warn!(%error, path = %dir.display(), "reading page access checkpoint failed");
                    self.page_gc_metrics.checkpoint_errors.inc();
                    rewrite = true;
                    reset = true;
                    Default::default()
                }
            };
            let mut missing_total = 0;
            let mut corrupt_total = 0;
            let resident_blocks = slots.into_iter().map(|slot| (slot, None)).chain(
                catalog
                    .into_iter()
                    .flat_map(|blocks| blocks.values())
                    .map(|block| (block.slot, Some(block))),
            );
            for (slot, catalog_block) in resident_blocks {
                let (resident, missing) = if sidecars || legacy.is_some() {
                    let Some(state) = self.page_lifecycle.recovery_block(slot) else {
                        continue;
                    };
                    let id = state.id.materialize();
                    let recovered = if let Some(records) = legacy.as_mut() {
                        records.remove(&id).unwrap_or_default()
                    } else {
                        PageAccessStore::load(&paged.dir_for(&id), &id, paged.page_size(), now)
                    };
                    let (resident, missing) = state.restore_ages(&recovered.records);
                    if recovered.corrupt {
                        corrupt_total += resident;
                    }
                    future += recovered.future as u64;
                    (resident, missing)
                } else if let Some(block) = catalog_block {
                    let known = replayed.get(&slot).map_or(0, ReplayedAges::known_count);
                    if reset && known != 0 {
                        self.page_lifecycle.recovered_pages(slot, true);
                    }
                    (block.pages, block.pages - if reset { 0 } else { known })
                } else {
                    self.page_lifecycle.recovered_pages(slot, reset)
                };
                if corrupt {
                    corrupt_total += resident;
                }
                missing_total += missing;
            }
            self.page_gc_metrics.corrupt.add(corrupt_total);
            self.page_gc_metrics.missing.add(missing_total);
            self.page_gc_metrics.future.add(future);
            journal.full |= rewrite;
            self.page_lifecycle.set_checkpoint_journal(shard, journal);
            if rewrite {
                self.page_lifecycle.begin_checkpoint_snapshot(shard);
            }
        }
    }

    pub(crate) async fn drain_page_mutations(&self) {
        self.page_mutations.drain().await;
        self.store.drain().await;
    }

    /// Complete one disk cleanup pass, including when page TTI or paged reads are disabled.
    pub async fn cleanup_page_files_once(&self) -> crate::page_gc::CleanupReport {
        self.cleanup_page_files_batch(usize::MAX, usize::MAX).await
    }

    pub(crate) async fn cleanup_page_files_batch(
        &self,
        scans: usize,
        deletes: usize,
    ) -> crate::page_gc::CleanupReport {
        let runtime = self.clone();
        self.page_mutations
            .run(async move {
                let report = runtime
                    .page_cleanup
                    .lock()
                    .await
                    .run_batch_with_budget(
                        &runtime.page_lifecycle,
                        scans,
                        deletes,
                        runtime.background_budget.as_deref(),
                        || runtime.acquire_background_io(None),
                    )
                    .await;
                runtime
                    .page_gc_metrics
                    .cleanup_scanned
                    .add(report.checked as u64);
                runtime
                    .page_gc_metrics
                    .cleanup_removed
                    .add(report.removed as u64);
                runtime
                    .page_gc_metrics
                    .cleanup_errors
                    .add(report.errors as u64);
                if report.completed_scan {
                    runtime
                        .page_gc_metrics
                        .cleanup_pending
                        .set(report.pending as f64);
                    runtime
                        .page_gc_metrics
                        .cleanup_scan_seconds
                        .set(report.scan_seconds);
                    runtime
                        .page_gc_metrics
                        .cleanup_scan_at
                        .set(runtime.page_clock.now() as f64 / 1000.0);
                }
                report
            })
            .await
    }

    /// Explicitly complete a disk cleanup pass. Normal startup uses the bounded
    /// background loop instead. Errors stay on disk for the next pass.
    pub async fn recover_page_file_cleanup(&self) {
        self.cleanup_page_files_once().await;
    }

    /// Complete one TTI scan and its deletion attempts, independent of batch limits.
    pub async fn gc_once(&self) -> GcReport {
        let mut cursor = self.page_scan.lock().await;
        *cursor = ScanCursor::default();
        let mut report = GcReport::default();
        loop {
            let batch = self.gc_batch(&mut cursor).await;
            report.checked += batch.checked;
            report.reclaimed += batch.reclaimed;
            report.bytes += batch.bytes;
            if batch.completed_scan {
                report.completed_scan = true;
                return report;
            }
            tokio::task::yield_now().await;
        }
    }

    pub(crate) async fn gc_next_batch(&self) -> GcReport {
        let mut cursor = self.page_scan.lock().await;
        self.gc_batch(&mut cursor).await
    }

    async fn gc_batch(&self, cursor: &mut ScanCursor) -> GcReport {
        let started = Instant::now();
        let lifecycle = self.page_lifecycle.clone();
        let age = self.current_tti_ms();
        let tti = (age > 0).then_some(age);
        let now = self.page_clock.now();
        let mut scan = std::mem::take(cursor);
        let (scan, candidates, stats) = tokio::task::spawn_blocking(move || {
            let (candidates, stats) = lifecycle.scan(&mut scan, 4096, now, tti, 64);
            (scan, candidates, stats)
        })
        .await
        .expect("page scanner panicked");
        *cursor = scan;
        self.page_gc_metrics.scanned.add(stats.checked as u64);
        let mut report = GcReport {
            checked: stats.checked,
            completed_scan: stats.completed,
            ..Default::default()
        };
        // Finish all candidates before the next scan interval. Disk concurrency,
        // deletion pacing, and revalidation still apply to every attempt.
        for block in stats.empty {
            self.cleanup_empty_block(block).await;
        }
        let work = futures::stream::iter(candidates.into_iter().map(|c| {
            let reason = c.reason;
            self.evict_page_candidate(c, reason)
        }));
        let mut work = work.buffer_unordered(self.page_gc_config.io_concurrency);
        while let Some(result) = work.next().await {
            if let Some(bytes) = result {
                report.reclaimed += 1;
                report.bytes += bytes;
            }
        }
        if let Some((seconds, retries)) = cursor.record_batch(
            started.elapsed().as_secs_f64(),
            stats.retries,
            stats.completed,
        ) {
            self.page_gc_metrics.scan_duration.set(seconds);
            self.page_gc_metrics.retries.set(retries as f64);
        }
        self.page_gc_metrics
            .batch_duration
            .observe(started.elapsed().as_secs_f64());
        report
    }

    pub(super) async fn evict_page_candidate(
        &self,
        candidate: GcCandidate,
        reason: usize,
    ) -> Option<u64> {
        self.evict_page_candidate_to_target(candidate, None, reason, self.capacity_bytes)
            .await
    }

    async fn evict_page_candidate_to_target(
        &self,
        candidate: GcCandidate,
        capacity: Option<crate::eviction::EvictionCandidate>,
        reason: usize,
        target: u64,
    ) -> Option<u64> {
        let runtime = self.clone();
        self.page_mutations.run(async move {
            runtime.background_delete().await;
            let _io = runtime.acquire_background_io(None).await?;
            let block = &candidate.block;
            let _gate = block.lock().await;
            if capacity.as_ref().is_some_and(|ticket| !runtime.lru.candidate_is_current(ticket)) {
                return None;
            }
            if reason == 1 && (runtime.capacity_bytes == 0 || runtime.resident_bytes() <= target) { return None; }
            let age = runtime.current_tti_ms();
            if reason == 0 && age == 0 { return None; }
            let tti = (reason == 0).then_some(age);
            if !block.claim(&candidate, runtime.page_clock.now(), tti) {return None;}
            let paged = runtime.paged.as_ref()?;
            let page = candidate.page;
            let id = &block.id.materialize();
            let (bytes, last_sidecar_page) = runtime.index.get(id).map_or((0, false), |meta| {
                let last = !paged.journaled() && runtime.index.uses_catalog()
                    && matches!(meta.form, BlockForm::Paged { ref present, .. } if present.count() == 1);
                (talon_core::page_len(meta.len, paged.page_size(), page), last)
            });
            let removed = if last_sidecar_page {
                // The compact row retires with its final page. Retry a failed
                // directory unlink before removing that page from accounting.
                paged.delete_block_async(id).await
            } else {
                paged.evict_page_async(id, page).await
            };
            if let Err(error) = removed {
                block.abort(&candidate, reason); runtime.page_gc_metrics.delete_errors.inc();
                tracing::warn!(block = %id, page = page.0, %error, "page unlink failed; retaining accounting for retry");
                return None;
            }
            runtime.l1.remove_page(id, page);
            #[cfg(test)]
            crate::page_access_store::crash_barrier("last_page_unlink").unwrap();
            if !paged.journaled() {
                runtime.index.clear_page(id, page);
            }
            runtime.metrics.record_eviction(); runtime.refresh_l1_metrics();
            runtime.page_gc_metrics.deleted[reason].inc(); runtime.page_gc_metrics.bytes[reason].add(bytes);
            // A durable catalog completion already retires the page and
            // removes the block row when its last page is gone.
            if !paged.journaled() && !last_sidecar_page && !block.has_pages() {
                match paged.delete_block_async(id).await {
                    Ok(()) => {
                        block.cleanup_finished();
                        if runtime.index.summary(id).is_some_and(|m| matches!(m.shape, BlockShape::Paged { .. })) {
                            runtime.index.remove(id);
                        }
                    }
                    Err(error) => {runtime.page_gc_metrics.delete_errors.inc(); tracing::warn!(block = %id, %error, "empty page directory cleanup failed");}
                }
            }
            Some(bytes)
        }).await
    }

    async fn cleanup_empty_block(&self, block: PagedMutation) {
        let runtime = self.clone();
        self.page_mutations
            .run(async move {
                runtime.background_delete().await;
                let _io = runtime.acquire_background_io(None).await;
                let _gate = block.lock().await;
                if block.has_pages() {
                    return;
                }
                let Some(paged) = &runtime.paged else {
                    return;
                };
                let id = block.id.materialize();
                match paged.delete_block_async(&id).await {
                    Ok(()) => {
                        block.cleanup_finished();
                        if runtime
                            .index
                            .summary(&id)
                            .is_some_and(|m| matches!(m.shape, BlockShape::Paged { .. }))
                        {
                            runtime.index.remove(&id);
                        }
                    }
                    Err(error) => {
                        runtime.page_gc_metrics.delete_errors.inc();
                        tracing::warn!(%error, "empty block cleanup retry failed");
                    }
                }
            })
            .await;
    }

    /// Retire an entire stale block in one owned mutation. Page count affects
    /// disk pacing, never which subset of the block is selected for eviction.
    #[cfg(test)]
    pub(super) async fn unlink_stale_block(&self, candidate: crate::eviction::StaleBlockCandidate) {
        self.unlink_stale_block_for(candidate, None).await;
    }

    /// Ownership supplies the observed placement after paying deletion credits.
    pub(super) async fn unlink_stale_block_for(
        &self,
        candidate: crate::eviction::StaleBlockCandidate,
        membership: Option<Arc<super::MembershipSnapshot>>,
    ) -> bool {
        self.unlink_stale_block_inner(candidate, membership, false, None)
            .await
    }

    pub(super) async fn unlink_stale_block_prepaid(
        &self,
        candidate: crate::eviction::StaleBlockCandidate,
    ) {
        self.unlink_stale_block_inner(candidate, None, true, None)
            .await;
    }

    pub(super) async fn unlink_idle_block(
        &self,
        candidate: crate::eviction::StaleBlockCandidate,
        now: u64,
    ) {
        self.unlink_stale_block_inner(candidate, None, false, Some(now))
            .await;
    }

    pub(super) async fn unlink_idle_small(
        &self,
        small: Arc<SmallObjectStore>,
        unit: CacheUnit,
        ticket: Arc<crate::small_store::policy::SmallAccess>,
        now: u64,
    ) {
        let runtime = self.clone();
        self.page_mutations
            .run(async move {
                runtime.background_delete().await;
                let _io = runtime.acquire_background_io(None).await;
                let block = unit.block().clone();
                let whole = matches!(&unit, CacheUnit::Whole(_));
                let state = runtime.page_lifecycle.block(&block);
                {
                    let _gate = state.lock().await;
                    let settings = runtime.clone();
                    match small
                        .delete_idle(unit, ticket, move || {
                            (
                                now.max(crate::eviction::access_millis()),
                                settings.current_tti_ms(),
                            )
                        })
                        .await
                    {
                        Ok(true) => {
                            if whole {
                                runtime.invalidate_l1(&block);
                            }
                            runtime.metrics.record_eviction();
                        }
                        Ok(false) => {}
                        Err(error) => {
                            tracing::warn!(%block, %error, "small object idle unlink failed")
                        }
                    }
                }
            })
            .await;
    }

    pub(super) async fn unlink_small_gc(
        &self,
        candidate: crate::small_store::SmallGcCandidate,
        revision: u64,
        membership: Option<Arc<super::MembershipSnapshot>>,
    ) {
        let runtime = self.clone();
        self.page_mutations
            .run(async move {
                let deadline = membership.as_ref().map(|view| view.valid_until);
                let Some(_io) = runtime.acquire_background_io(deadline).await else {
                    return;
                };
                let block = candidate.unit.block().clone();
                let whole = matches!(candidate.unit, CacheUnit::Whole(_));
                let state = if deadline.is_some() {
                    runtime.page_lifecycle.mutation(BlockKey::new(&block))
                } else {
                    runtime.page_lifecycle.block(&block)
                };
                if let Some(_gate) = before_deadline(deadline, state.lock()).await {
                    let validator = runtime.clone();
                    let small = runtime.small.as_ref().unwrap();
                    match small
                        .delete_gc(candidate, revision, deadline, move || {
                            membership.as_ref().map_or(true, |view| {
                                uncontended(validator.membership.try_lock())
                                    .is_some_and(|held| ownership_authorized(held.as_deref(), view))
                            })
                        })
                        .await
                    {
                        Ok(true) => {
                            if whole {
                                runtime.invalidate_l1(&block);
                            }
                            runtime.metrics.record_eviction();
                        }
                        Ok(false) => {}
                        Err(error) => {
                            runtime.page_gc_metrics.delete_errors.inc();
                            tracing::warn!(%block, %error, "small object GC unlink failed");
                        }
                    }
                }
                drop(state);
            })
            .await;
    }

    async fn unlink_stale_block_inner(
        &self,
        candidate: crate::eviction::StaleBlockCandidate,
        membership: Option<Arc<super::MembershipSnapshot>>,
        prepaid: bool,
        idle_at: Option<u64>,
    ) -> bool {
        let runtime = self.clone();
        self.page_mutations.run(async move {
            let ownership_deadline = membership.as_ref().map(|view| view.valid_until);
            let reason = if ownership_deadline.is_some() { 4 } else { 3 };
            if ownership_deadline.is_none() && !prepaid {
                if let Some(budget) = &runtime.background_budget {
                    budget.delete_units(candidate.units as u64).await;
                }
            }
            let Some(io) = runtime.acquire_background_io(ownership_deadline).await else { return false; };
            let state = if ownership_deadline.is_some() {
                runtime.page_lifecycle.mutation(BlockKey::new(&candidate.block))
            } else {
                runtime.page_lifecycle.block(&candidate.block)
            };
            {
                let Some(_gate) = before_deadline(ownership_deadline, state.lock()).await else { return false; };
                if idle_at.is_some_and(|now| !candidate.is_idle(now.max(crate::eviction::access_millis()), runtime.current_tti_ms())) { return false; }
                let id = &candidate.block;
                let claim;
                // Claim cleanup can wait for the operation stripe. Return the
                // shared I/O permit first, with the block gate still held.
                let io_permit = io;
                let bytes = if ownership_deadline.is_some() && runtime.index.uses_catalog() {
                    let Some(observed) = state.try_claim_catalog_ownership(&candidate) else { return false; };
                    let (acquired, bytes) = observed;
                    claim = acquired;
                    bytes
                } else {
                    if !runtime.lru.stale_candidate_is_current(&candidate) { return false; }
                    let Some(acquired) = state.claim_all_pages() else { return false; };
                    claim = acquired;
                    // A reader may have completed before the block claim.
                    if !runtime.lru.stale_candidate_is_current(&candidate) { return false; }
                    runtime.index.get(id).map_or(0, |meta| meta.resident_bytes())
                };
                let pages = claim.len();
                let compact = if let Some(small) = &runtime.small {
                    let Some(compact) = small.recency_for_unlink(ownership_deadline.is_some()) else { return false; };
                    compact
                } else {
                    false
                };
                if membership.as_ref().is_some_and(|view|
                    !uncontended(runtime.membership.try_lock())
                        .is_some_and(|held| ownership_authorized(held.as_deref(), view))) { return false; }
                let whole = if compact {
                    runtime.store.delete(id).await
                } else {
                    runtime.delete_whole(id).await
                };
                if let Err(error) = whole {
                    runtime.page_gc_metrics.delete_errors.inc();
                    tracing::warn!(block = %id, %error, "stale block unlink failed; retaining accounting");
                    return false;
                }
                if let Some(small) = runtime.small.as_ref().filter(|_| !compact) {
                    if let Err(error) = small.delete(&CacheUnit::ExactRange(id.clone())).await {
                        tracing::warn!(block = %id, %error, "exact range unlink failed");
                        return false;
                    }
                }
                if let Some(paged) = runtime.paged.as_ref().filter(|_| pages > 0) {
                    if let Err(error) = paged.delete_block_async(id).await {
                        runtime.page_gc_metrics.delete_errors.inc();
                        tracing::warn!(block = %id, %error, "stale paged block unlink failed; retaining accounting");
                        return false;
                    }
                }
                runtime.invalidate_l1(id);
                runtime.index.remove(id);
                runtime.lru.remove_tracked_block(id);
                drop(io_permit);
                drop(claim);
                runtime.metrics.record_eviction();
                if pages > 0 {
                    runtime.page_gc_metrics.deleted[reason].add(pages as u64);
                    runtime.page_gc_metrics.bytes[reason].add(bytes);
                }
                true
            }
        }).await
    }

    /// Capacity and superseded page eviction share the same commit protocol as TTI.
    pub(super) async fn unlink_units(
        &self,
        units: Vec<crate::eviction::EvictionCandidate>,
        reason: usize,
    ) {
        self.unlink_units_to_target(units, reason, self.capacity_bytes)
            .await;
    }

    pub(super) async fn unlink_units_to_target(
        &self,
        units: Vec<crate::eviction::EvictionCandidate>,
        reason: usize,
        target: u64,
    ) {
        if units.is_empty() {
            return;
        }
        // Capture generations before the first await, not after earlier deletions finish.
        let candidates: Vec<_> = units
            .into_iter()
            .map(|unit| {
                let page = match &unit.unit {
                    CacheUnit::Page(id, page) => self.page_lifecycle.block(id).candidate(*page),
                    _ => None,
                };
                (unit, page)
            })
            .collect();
        let work =
            futures::stream::iter(candidates.into_iter().map(|(unit, candidate)| async move {
                match unit.unit.clone() {
                    CacheUnit::Page(_, _) => {
                        if let Some(c) = candidate {
                            self.evict_page_candidate_to_target(c, Some(unit), reason, target).await;
                        }
                    }
                    CacheUnit::ExactRange(id) => {
                        let state = self.page_lifecycle.block(&id);
                        let runtime = self.clone();
                        self.page_mutations.run(async move {
                            runtime.background_delete().await;
                            let _io = runtime.acquire_background_io(None).await;
                            let _gate = state.lock().await;
                            if reason == 1 && (runtime.capacity_bytes == 0 || runtime.resident_bytes() <= target) {
                                return;
                            }
                            if !runtime.lru.candidate_is_current(&unit) { return; }
                            if let Some(small) = &runtime.small {
                                if let Err(error) = small.delete(&unit.unit).await {
                                    tracing::warn!(block = %id, %error, "exact range unlink failed");
                                    return;
                                }
                            }
                            runtime.lru.remove(&unit.unit);
                            runtime.metrics.record_eviction();
                        }).await;
                    }
                    CacheUnit::Whole(id) => {
                        let state = self.page_lifecycle.block(&id);
                        let runtime = self.clone();
                        self.page_mutations
                        .run(async move {
                            runtime.background_delete().await;
                            let _io = runtime.acquire_background_io(None).await;
                            let _gate = state.lock().await;
                            if reason == 1
                                && (runtime.capacity_bytes == 0
                                    || runtime.resident_bytes() <= target)
                            {
                                return;
                            }
                            if !runtime.lru.candidate_is_current(&unit) {
                                return;
                            }
                            // A stale whole candidate must never delete newly
                            // materialized pages through a directory fallback.
                            if state.has_pages() {
                                return;
                            }
                            if let Err(error) = runtime.delete_whole(&id).await {
                                tracing::warn!(block = %id, %error, "whole block unlink failed");
                                return;
                            }
                            runtime.invalidate_l1(&id);
                            runtime.index.remove(&id);
                            runtime.lru.remove(&CacheUnit::Whole(id));
                            runtime.metrics.record_eviction();
                        })
                        .await;
                    }
                }
            }));
        let concurrency = if reason == 1 {
            self.page_gc_config.io_concurrency
        } else {
            1
        };
        let mut work = work.buffer_unordered(concurrency);
        while work.next().await.is_some() {}
    }

    /// Attempt a checkpoint of all pending shards. An overlapping checkpoint
    /// owner causes an empty report. The scheduler advances one shard per tick.
    pub async fn checkpoint_access_times(&self) -> CheckpointReport {
        self.checkpoint_shards(true, Flush::Periodic(None)).await
    }

    #[cfg(test)]
    pub(crate) async fn checkpoint_next_shard(&self) -> CheckpointReport {
        self.checkpoint_shards(false, Flush::Periodic(None)).await
    }

    pub(super) async fn checkpoint_periodic(&self, stop: &tokio::sync::watch::Receiver<bool>) {
        self.checkpoint_shards(false, Flush::Periodic(Some(stop.clone())))
            .await;
    }

    #[cfg(test)]
    pub(super) async fn checkpoint_pages_on_shutdown(
        &self,
        deadline: tokio::time::Instant,
        bytes: usize,
    ) -> usize {
        self.flush_shutdown_access(&Flush::shutdown(deadline, bytes))
            .await
            .bytes as usize
    }

    pub(super) async fn flush_shutdown_access(&self, flush: &Flush) -> CheckpointReport {
        self.checkpoint_shards(true, flush.clone()).await
    }

    async fn checkpoint_shards(&self, all: bool, flush: Flush) -> CheckpointReport {
        if self.paged.is_none() || !self.page_lifecycle.tracks_access() || flush.check().is_err() {
            return CheckpointReport::default();
        }
        let Ok(mut cursor) = self.page_checkpoint.clone().try_lock_owned() else {
            return CheckpointReport::default();
        };
        let runtime = self.clone();
        // The owned task retains publication serialization if the caller is dropped.
        self.page_mutations.run(async move {
            let mut report = CheckpointReport::default();
            if all {
                cursor.inventory = None;
            }
            let budget = runtime.background_budget.as_deref().unwrap_or_else(|| {
                runtime.fallback_access_budget.get_or_init(|| {
                    crate::background::BackgroundBudget::new(&WorkerConfig::default())
                })
            });
            for step in 0..if all { SHARDS } else { 1 } {
                if flush.check().is_err() || flush.byte_limit() == 0 {
                    break;
                }
                let shard = cursor.shard;
                cursor.shard = (shard + 1) % SHARDS;
                let remaining = if all { SHARDS - step } else { SHARDS - shard };
                let mut progress = CheckpointProgress::default();
                let result = runtime.checkpoint_shard(shard, remaining, &mut cursor.inventory, &flush, budget, &mut progress).await;
                report.bytes += progress.bytes as u64;
                if progress.bytes > 0 {
                    runtime.page_gc_metrics.checkpoint_bytes.add(progress.bytes as u64);
                }
                if progress.saved {
                    runtime.page_gc_metrics.checkpoint_at.set(runtime.page_clock.now() as f64 / 1000.0);
                }
                match result {
                    Ok(blocks) => report.blocks += blocks,
                    Err(error) if error.downcast_ref::<std::io::Error>().is_some_and(|err| {
                        err.kind() == std::io::ErrorKind::Interrupted
                    }) => {}
                    Err(error) => {
                        report.failures += 1;
                        runtime.page_gc_metrics.checkpoint_errors.inc();
                        tracing::warn!(shard, %error, "page shard checkpoint failed; keeping dirty state");
                    }
                }
            }
            if all || cursor.shard == 0 {
                cursor.inventory = None;
            }
            if report.failures > 0 || (!flush.is_shutdown() && (all || cursor.shard == 0)) {
                runtime.refresh_checkpoint_metrics(&flush).await;
            }
            report
        }).await
    }

    async fn checkpoint_shard(
        &self,
        shard: usize,
        remaining: usize,
        inventory: &mut Option<CheckpointInventory>,
        flush: &Flush,
        budget: &crate::background::BackgroundBudget,
        progress: &mut CheckpointProgress,
    ) -> anyhow::Result<usize> {
        let paged = self.paged.as_ref().expect("paged access tracking");
        let life = &self.page_lifecycle;
        let gate = life.checkpoint_gate(shard);
        let mut journal = flush.wait(gate.lock()).await?;
        let mut cut = if flush.is_shutdown() {
            life.checkpoint_cut(shard, Preparation::Try)?
        } else {
            let life = life.clone();
            flush
                .blocking(move |flush| life.checkpoint_cut(shard, flush.preparation()))
                .await?
        };
        if !cut.dirty {
            if let Some(inventory) = inventory {
                inventory.take_shard(shard);
            }
            return Ok(0);
        }
        let full = if flush.is_shutdown() {
            if cut.snapshot_required || journal.full || journal.generation == 0 {
                return Ok(0);
            }
            false
        } else {
            cut.snapshot_required || journal.compact()
        };
        if full && inventory.is_none() {
            #[cfg(test)]
            BEFORE_ACCESS_INVENTORY.with(|probe| {
                if let Some(probe) = probe.take() {
                    probe();
                }
            });
            let life = life.clone();
            *inventory = Some(
                flush
                    .blocking(move |flush| {
                        CheckpointInventory::gather_interruptible(&life, shard, remaining, flush)
                    })
                    .await?,
            );
        }
        let slots = inventory
            .as_mut()
            .map(|inventory| inventory.take_shard(shard))
            .unwrap_or_default();
        if full {
            // New members missed by inventory also appear in the dirty walk.
            let life = life.clone();
            cut = flush
                .blocking(move |flush| life.start_checkpoint_snapshot(shard, flush.preparation()))
                .await?;
        }
        let mut scan = CheckpointScan {
            shard,
            ceiling: cut.ceiling,
            membership: cut.membership,
            full,
            slots: if full { slots } else { Vec::new() },
            next_slot: 0,
            dirty_cursor: 0,
            dirty: Vec::new().into_iter(),
            active: None,
        };
        let dir = paged.root().join(format!("{shard:02x}"));
        let probe = dir.clone();
        if !flush.blocking(move |_| probe.try_exists()).await? {
            return Ok(0);
        }
        let mut writer = Writer::open(
            &dir,
            paged.page_size(),
            &mut journal,
            full,
            flush,
            Some(budget),
            self.background_io_slots(),
        )
        .await?;
        let result = async {
            if !full {
                loop {
                    let capacity = writer.frame_capacity() / GROUP_HEADER;
                    let removed = if flush.is_shutdown() {
                        life.checkpoint_tombstones(
                            shard,
                            cut.membership,
                            capacity,
                            Preparation::Try,
                        )?
                    } else {
                        let life = life.clone();
                        flush
                            .blocking(move |flush| {
                                life.checkpoint_tombstones(
                                    shard,
                                    cut.membership,
                                    capacity,
                                    flush.preparation(),
                                )
                            })
                            .await?
                    };
                    let mut capacity = writer.frame_capacity();
                    let mut through = None;
                    for (revision, removal) in removed {
                        let size = if removal.page.is_some() {
                            MAX_REMOVAL_BYTES
                        } else {
                            GROUP_HEADER
                        };
                        let Some(left) = capacity.checked_sub(size) else {
                            if through.is_none() {
                                return Err(
                                    std::io::Error::from(std::io::ErrorKind::Interrupted).into()
                                );
                            }
                            break;
                        };
                        capacity = left;
                        writer.push_tombstone(removal.address, removal.page).await?;
                        through = Some(revision);
                    }
                    let Some(through) = through else { break };
                    writer.flush_frame().await?;
                    #[cfg(test)]
                    AFTER_ACCESS_TOMBSTONE_SYNC.with(|probe| {
                        if let Some(probe) = probe.take() {
                            probe();
                        }
                    });
                    if flush.is_shutdown() {
                        flush.check()?;
                        life.acknowledge_tombstones(shard, through, Preparation::Try)?;
                    } else {
                        let life = life.clone();
                        // The frame is durable. Keep the shard until its
                        // removals are retired, including during stop.
                        tokio::task::spawn_blocking(move || {
                            life.acknowledge_tombstones(shard, through, Preparation::Wait)
                        })
                        .await??;
                    }
                }
            }

            let mut blocks = 0;
            loop {
                flush.check()?;
                let capacity = writer.frame_capacity();
                if capacity < MIN_PAGE_GROUP {
                    return Err(std::io::Error::from(std::io::ErrorKind::Interrupted).into());
                }
                #[cfg(test)]
                BEFORE_ACCESS_SAMPLE.with(|probe| {
                    if let Some(probe) = probe.take() {
                        probe();
                    }
                });
                let life_owned = life.clone();
                let (next_scan, mut frame, done) = flush
                    .blocking(move |flush| {
                        let (frame, done) = scan.sample(&life_owned, flush, capacity)?;
                        Ok((scan, frame, done))
                    })
                    .await?;
                scan = next_scan;
                #[cfg(test)]
                if !full {
                    AFTER_ACCESS_DELTA_SAMPLE.with(|probe| {
                        if let Some(probe) = probe.take() {
                            probe();
                        }
                    });
                }
                for chunk in &frame.chunks {
                    if chunk.replace {
                        writer.push_tombstone(chunk.sample.address, None).await?;
                    }
                    writer
                        .push_ages(chunk.sample.address, &frame.pages[chunk.records.clone()])
                        .await?;
                }
                blocks += frame.blocks;
                if !full {
                    let summaries = std::mem::take(&mut frame.summaries);
                    if !frame.chunks.is_empty() {
                        writer.flush_frame().await?;
                        #[cfg(test)]
                        AFTER_ACCESS_FRAME_SYNC.with(|probe| {
                            if let Some(probe) = probe.take() {
                                probe();
                            }
                        });
                        if flush.is_shutdown() {
                            frame.acknowledge(life, cut.membership, flush)?;
                        } else {
                            let life = life.clone();
                            tokio::task::spawn_blocking(move || {
                                frame.acknowledge(&life, cut.membership, &Flush::Periodic(None))
                            })
                            .await??;
                        }
                    }
                    if !summaries.is_empty() {
                        let life = life.clone();
                        let acknowledge = move |flush: &Flush| {
                            for sample in summaries {
                                flush.check()?;
                                sample.acknowledge(
                                    &life,
                                    cut.membership,
                                    &[],
                                    flush.preparation(),
                                )?;
                            }
                            Ok(())
                        };
                        if flush.is_shutdown() {
                            acknowledge(flush)?;
                        } else {
                            flush.blocking(acknowledge).await?;
                        }
                    }
                }
                if done {
                    break;
                }
            }
            if full {
                #[cfg(test)]
                BEFORE_ACCESS_SNAPSHOT_PUBLISH.with(|probe| {
                    if let Some(probe) = probe.take() {
                        probe();
                    }
                });
                let life = life.clone();
                flush
                    .blocking(move |flush| {
                        life.verify_snapshot_cut(shard, cut.membership, flush.preparation())
                    })
                    .await?;
            }
            writer.finish(&mut journal).await?;
            if full {
                #[cfg(test)]
                AFTER_ACCESS_SNAPSHOT_PUBLISH.with(|probe| {
                    if let Some(probe) = probe.take() {
                        probe();
                    }
                });
                let life = self.page_lifecycle.clone();
                // The new baseline and its matching log are already durable.
                tokio::task::spawn_blocking(move || {
                    life.finish_checkpoint_snapshot(shard, cut, Preparation::Wait)
                })
                .await??;
            }
            Ok(blocks)
        }
        .await;
        progress.bytes = writer.written();
        progress.saved = writer.made_progress();
        writer.record_progress(&mut journal);
        result
    }

    async fn refresh_checkpoint_metrics(&self, flush: &Flush) {
        let life = self.page_lifecycle.clone();
        let Ok(backlog) = flush
            .blocking(move |flush| life.checkpoint_backlog_with(flush))
            .await
        else {
            return;
        };
        let oldest_dirty = backlog
            .oldest_dirty
            .map_or(0, |since| self.page_clock.now().saturating_sub(since));
        let oldest_structural = backlog
            .oldest_structural
            .map_or(0.0, |since| since.elapsed().as_secs_f64());
        self.page_gc_metrics
            .dirty_blocks
            .set(backlog.dirty_blocks as f64);
        self.page_gc_metrics
            .pending_deletions
            .set(backlog.pending_deletions as f64);
        self.page_gc_metrics
            .pending_rebuilds
            .set(backlog.pending_rebuilds as f64);
        self.page_gc_metrics
            .dirty_age
            .set((oldest_dirty as f64 / 1000.0).max(oldest_structural));
    }
}

fn ownership_authorized(
    current: Option<&super::MembershipSnapshot>,
    expected: &super::MembershipSnapshot,
) -> bool {
    let now = Instant::now();
    now < expected.valid_until
        && current
            .is_some_and(|view| view.generation == expected.generation && now < view.valid_until)
}

pub(crate) async fn before_deadline<F: std::future::Future>(
    deadline: Option<Instant>,
    work: F,
) -> Option<F::Output> {
    match deadline {
        Some(at) => tokio::time::timeout_at(tokio::time::Instant::from_std(at), work)
            .await
            .ok(),
        None => Some(work.await),
    }
}

pub(crate) fn uncontended<T>(result: std::sync::TryLockResult<T>) -> Option<T> {
    match result {
        Err(std::sync::TryLockError::WouldBlock) => None,
        acquired => Some(acquired.unwrap()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::Catalog;
    use crate::page_access_store::CacheRootLock;
    use bytes::Bytes;
    use talon_core::{ObjectStat, WorkerConfig};

    #[test]
    fn discarded_delta_frame_neither_owns_the_shard_nor_reacquires_the_directory() {
        let index = Arc::new(BlockIndex::new());
        let life = PageLifecycle::with_index(index.clone(), true);
        let first = block();
        let shard = crate::page_lifecycle::disk_shard(&first);
        let blocks: Vec<_> = (0..)
            .map(|offset| BlockId {
                offset,
                ..first.clone()
            })
            .filter(|id| crate::page_lifecycle::disk_shard(id) == shard)
            .take(128)
            .collect();
        for id in &blocks {
            life.block(id)
                .register_fixture(PageIndex(0), Some(10), 10, true);
        }
        let cut = life.checkpoint_cut(shard, Preparation::Wait).unwrap();
        let mut scan = CheckpointScan {
            shard,
            ceiling: cut.ceiling,
            membership: cut.membership,
            full: false,
            slots: Vec::new(),
            next_slot: 0,
            dirty_cursor: 0,
            dirty: Vec::new().into_iter(),
            active: None,
        };
        let (frame, done) = scan
            .sample(&life, &Flush::Periodic(None), 4 * MIN_PAGE_GROUP)
            .unwrap();
        assert!(!done);
        assert_eq!(frame.chunks.len(), 4);
        assert_eq!(frame.pages.len(), 4);
        // No dirty ownership was taken during sampling and discarding work
        // while another writer owns the directory cannot wait for that lock.
        let (ready, locked) = std::sync::mpsc::channel();
        let (released, release) = std::sync::mpsc::channel();
        let guard = std::thread::spawn(move || {
            index.with_directory_writer(|_| {
                ready.send(()).unwrap();
                release.recv_timeout(Duration::from_secs(2)).is_ok()
            })
        });
        locked.recv().unwrap();
        drop(frame);
        let _ = released.send(());
        assert!(guard.join().unwrap());
        assert_eq!(life.dirty_summary(), (blocks.len(), Some(10)));
    }

    struct UnusedOrigin;

    #[async_trait::async_trait]
    impl BackendStore for UnusedOrigin {
        async fn fetch_range(&self, _: &ObjectId, _: u64, _: u64) -> talon_core::Result<Bytes> {
            panic!("cache eviction must not fetch origin data")
        }

        async fn head(&self, _: &ObjectId) -> talon_core::Result<ObjectStat> {
            panic!("cache eviction must not stat origin data")
        }
    }

    fn runtime(root: &Path) -> (WorkerRuntime, Arc<Catalog>, WorkerConfig) {
        let config = WorkerConfig {
            small_object_threshold_bytes: 0,
            block_size: 16,
            capacity_bytes: 1 << 20,
            l1_capacity_bytes: 0,
            l2_page_size_bytes: 4,
            page_tti_hours: 0,
            ..Default::default()
        };
        let lock = Arc::new(CacheRootLock::acquire(root).unwrap());
        let scope = root.join("default/shared");
        std::fs::create_dir_all(&scope).unwrap();
        let service = crate::catalog::service(lock.clone()).unwrap();
        let catalog =
            Catalog::with_service(&service, &scope, crate::catalog::transaction_budget(), None)
                .unwrap();
        let path = "paged";
        catalog
            .register(path, config.l2_page_size_bytes as u32)
            .unwrap();
        let paged = PagedBlockStore::open(scope.join(path), config.l2_page_size_bytes as u32)
            .unwrap()
            .with_catalog(catalog.clone(), path.into())
            .with_root_lock(lock.clone());
        let worker = WorkerRuntime::new_with_l1(
            WholeBlockStore::open_with_catalog(
                &scope,
                Arc::new(crate::fd_cache::FdCache::new(
                    config.whole_fd_cache_capacity,
                )),
                catalog.clone(),
            )
            .unwrap(),
            Some(paged),
            Arc::new(catalog.index(config.l2_page_size_bytes as u32)),
            Arc::new(InFlightLoads::new()),
            Arc::new(UnusedOrigin),
            config.block_size,
            config.capacity_bytes,
            0,
            0,
            WorkerMetrics::new(config.capacity_bytes),
        )
        .with_page_gc(PageGcConfig::from(&config))
        .unwrap();
        (worker, catalog, config)
    }

    fn block() -> BlockId {
        BlockId::new(
            ObjectId::new(Backend::S3, "bucket", "key"),
            0,
            16,
            Version::new("v1"),
        )
    }

    async fn evict(worker: &WorkerRuntime, config: &WorkerConfig, stale: bool) {
        if stale {
            let candidates = worker.lru.idle_candidates(
                &mut (0, 0),
                crate::eviction::access_millis() + 1,
                0,
                16,
                16,
            );
            assert_eq!(candidates.len(), 1);
            worker
                .unlink_stale_block(candidates.into_iter().next().unwrap())
                .await;
        } else {
            super::super::async_eviction::EvictionCycle::new(worker.resident_bytes(), config)
                .tick(worker)
                .await;
        }
    }

    #[tokio::test]
    async fn whole_eviction_retains_catalog_failure_accounting() {
        for stale in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let (worker, catalog, config) = runtime(root.path());
            worker
                .admit_cached_block(
                    &CachedBlockPutRequest {
                        block: block(),
                        object_len: 16,
                        body_len: 16,
                    },
                    Bytes::from_static(&[1; 16]),
                )
                .await
                .unwrap();
            assert!(matches!(
                worker.index.get(&block()).unwrap().form,
                BlockForm::Whole
            ));
            let allocated = worker.resident_bytes();
            assert!(allocated > 0);
            assert!(catalog.recover("paged").unwrap().unwrap().is_empty());
            let disk_id = catalog.disk_id("whole", &block()).unwrap().unwrap();
            let path = disk_id.path(&worker.store.root().join("whole"), "blk");
            catalog.poison();

            evict(&worker, &config, stale).await;

            assert!(worker.store.scan_allocated().is_err());
            assert!(path.exists());
            assert!(worker.index.get(&block()).is_some());
            assert_eq!(
                worker
                    .cached_block_range(&block(), 0, 16)
                    .await
                    .unwrap()
                    .unwrap(),
                Bytes::from_static(&[1; 16])
            );
            assert!(!worker.lru.is_empty());
            assert_eq!(worker.resident_bytes(), allocated);
        }
    }

    #[tokio::test]
    async fn delayed_whole_miss_keeps_a_refilled_block() {
        let root = tempfile::tempdir().unwrap();
        let (worker, _, config) = runtime(root.path());
        let id = block();
        let request = CachedBlockPutRequest {
            block: id.clone(),
            object_len: 16,
            body_len: 16,
        };
        worker
            .admit_cached_block(&request, Bytes::from_static(&[1; 16]))
            .await
            .unwrap();
        let old = worker.index.whole_and_touch(&id).unwrap().unwrap();
        evict(&worker, &config, true).await;
        assert!(worker.index.get(&id).is_none());
        worker
            .admit_cached_block(&request, Bytes::from_static(&[2; 16]))
            .await
            .unwrap();

        assert!(matches!(
            worker.store.get_range_bytes_at(&id, Some(old), 0, 16).await,
            Err(talon_core::Error::NotFound(_))
        ));
        worker
            .forget_missing_l2_parent(&id, Some(old))
            .await
            .unwrap();
        assert_eq!(
            worker
                .cached_block_range(&id, 0, 16)
                .await
                .unwrap()
                .unwrap(),
            Bytes::from_static(&[2; 16])
        );
        assert_eq!(worker.lru.block_candidates(&id).len(), 1);
    }

    #[tokio::test]
    async fn delayed_whole_miss_keeps_same_address_repair_after_reopen() {
        let root = tempfile::tempdir().unwrap();
        let id = block();
        let repaired = Bytes::from_static(&[2; 16]);
        let (worker, catalog, _) = runtime(root.path());
        let request = CachedBlockPutRequest {
            block: id.clone(),
            object_len: 16,
            body_len: 16,
        };
        worker
            .admit_cached_block(&request, Bytes::from_static(&[1; 16]))
            .await
            .unwrap();
        let address = catalog.disk_id("whole", &id).unwrap().unwrap();
        std::fs::remove_file(address.path(&worker.store.root().join("whole"), "blk")).unwrap();
        assert!(matches!(
            worker
                .store
                .get_range_bytes_at(&id, Some(address), 0, 16)
                .await,
            Err(talon_core::Error::NotFound(_))
        ));

        // Run the repair between the observed miss and its delayed cleanup.
        worker
            .admit_cached_block(&request, repaired.clone())
            .await
            .unwrap();
        assert_eq!(catalog.disk_id("whole", &id).unwrap(), Some(address));
        worker
            .forget_missing_l2_parent(&id, Some(address))
            .await
            .unwrap();
        assert_eq!(catalog.disk_id("whole", &id).unwrap(), Some(address));
        assert_eq!(
            worker.cached_block_range(&id, 0, 16).await.unwrap(),
            Some(repaired.clone())
        );
        drop(worker);
        drop(catalog);

        let (worker, catalog, _) = runtime(root.path());
        assert_eq!(catalog.disk_id("whole", &id).unwrap(), Some(address));
        assert_eq!(
            worker.cached_block_range(&id, 0, 16).await.unwrap(),
            Some(repaired)
        );
    }

    #[tokio::test]
    async fn whole_miss_recheck_propagates_lookup_error() {
        let root = tempfile::tempdir().unwrap();
        let (worker, catalog, _) = runtime(root.path());
        let id = block();
        worker
            .commit_cached_block(&id, Bytes::from_static(&[1; 16]))
            .await
            .unwrap();
        let address = catalog.disk_id("whole", &id).unwrap().unwrap();
        let path = address.path(&worker.store.root().join("whole"), "blk");
        std::fs::remove_file(&path).unwrap();
        std::os::unix::fs::symlink(&path, &path).unwrap();

        let error = worker
            .forget_missing_l2_parent(&id, Some(address))
            .await
            .unwrap_err();
        assert!(matches!(error, talon_core::Error::Io(e) if e.raw_os_error() == Some(libc::ELOOP)));
        assert_eq!(catalog.disk_id("whole", &id).unwrap(), Some(address));
        assert_eq!(worker.lru.block_candidates(&id).len(), 1);
    }

    #[tokio::test]
    async fn missing_whole_file_retires_shared_catalog_and_policy() {
        let root = tempfile::tempdir().unwrap();
        let (worker, catalog, _) = runtime(root.path());
        let id = block();
        worker
            .commit_cached_block(&id, Bytes::from_static(&[1; 16]))
            .await
            .unwrap();

        let disk_id = catalog.disk_id("whole", &id).unwrap().unwrap();
        std::fs::remove_file(disk_id.path(&worker.store.root().join("whole"), "blk")).unwrap();

        assert!(worker
            .cached_block_range(&id, 0, 16)
            .await
            .unwrap()
            .is_none());
        assert!(catalog.recover("whole").unwrap().unwrap().is_empty());
        assert!(worker.index.is_empty());
        assert_eq!(worker.lru.total_bytes(), 0);
    }

    #[tokio::test]
    async fn journaled_pages_checkpoint_and_restore_with_tti_disabled() {
        let root = tempfile::tempdir().unwrap();
        let id = block();
        let data = Bytes::from_static(b"data");
        let (worker, catalog, _) = runtime(root.path());
        assert_eq!(worker.current_tti_ms(), 0);
        let now = worker.page_clock.now() - 2;
        worker.page_clock.set(now);
        worker
            .commit_fetched_page(&id, PageIndex(0), 16, data.clone())
            .await
            .unwrap();
        worker
            .commit_fetched_page(&id, PageIndex(2), 16, data.clone())
            .await
            .unwrap();
        worker.page_clock.set(now + 1);
        assert_eq!(
            worker.cached_page(&id, PageIndex(2), 16).await.unwrap(),
            Some(data)
        );
        let state = worker.page_lifecycle.block(&id);
        assert_eq!(state.last_access(0), Some(now));
        assert_eq!(state.last_access(2), Some(now + 1));
        assert_eq!(worker.checkpoint_access_times().await.blocks, 1);
        worker.drain_page_mutations().await;
        drop(state);
        drop(worker);
        drop(catalog);

        let (worker, _, _) = runtime(root.path());
        let state = worker.page_lifecycle.block(&id);
        assert_eq!(state.last_access(0), Some(now));
        assert_eq!(state.last_access(2), Some(now + 1));
        let candidate = state.candidate(PageIndex(0)).unwrap();
        assert!(worker.evict_page_candidate(candidate, 2).await.is_some());
        let deletion = worker.checkpoint_access_times().await;
        assert_eq!(
            (deletion.blocks, deletion.bytes, deletion.failures),
            (0, 27, 0)
        );
        assert_eq!(state.page_keys(), vec![2]);
        let candidate = state.candidate(PageIndex(2)).unwrap();
        assert!(worker.evict_page_candidate(candidate, 2).await.is_some());
        worker.checkpoint_access_times().await;
        let paged = worker.paged.as_ref().unwrap();
        let shard = crate::page_lifecycle::disk_shard(&id);
        let dir = paged.root().join(format!("{shard:02x}"));
        let snapshot =
            crate::page_access_shard::load(&dir, shard, paged.page_size(), now + 1).unwrap();
        assert!(snapshot.records.is_empty());
        assert_eq!(worker.page_lifecycle.dirty_summary(), (0, None));
    }

    #[tokio::test]
    async fn page_capacity_rechecks_ticket_after_waiting_for_mutation_gate() {
        use futures::FutureExt;
        let root = tempfile::tempdir().unwrap();
        let (worker, _, _) = runtime(root.path());
        let id = block();
        let page = PageIndex(0);
        worker
            .commit_fetched_page(&id, page, 16, Bytes::from_static(b"data"))
            .await
            .unwrap();
        let bytes = worker.lru.total_bytes();
        assert!(bytes > 0);
        let state = worker.page_lifecycle.block(&id);
        let guard = state.lock_page_fill().await;
        let tickets = worker.lru.block_candidates(&id);
        assert_eq!(tickets.len(), 1);
        let unlink = tokio::spawn({
            let worker = worker.clone();
            async move { worker.unlink_units_to_target(tickets, 1, 0).await }
        });

        // Tokio queues later readers behind a pending writer. Once a shared
        // acquisition stalls, the unlink has selected the page and reached its gate.
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while state.lock_page_fill().now_or_never().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("capacity unlink did not queue at the page gate");
        let replacement = worker.lru.block_candidates(&id);
        assert_eq!(replacement.len(), 1);
        drop(guard);
        unlink.await.unwrap();

        assert_eq!(worker.lru.total_bytes(), bytes);
        assert_eq!(worker.resident_bytes(), bytes);
        assert_eq!(
            worker.cached_page(&id, page, 16).await.unwrap(),
            Some(Bytes::from_static(b"data"))
        );
    }

    #[tokio::test]
    async fn paged_eviction_retains_catalog_failure_accounting() {
        for stale in [false, true] {
            for poisoned in [false, true] {
                let root = tempfile::tempdir().unwrap();
                let (worker, catalog, config) = runtime(root.path());
                worker
                    .commit_fetched_page(&block(), PageIndex(0), 16, Bytes::from_static(b"data"))
                    .await
                    .unwrap();
                let allocated = worker.resident_bytes();
                assert!(allocated > 0);
                let disk_id = catalog.disk_id("paged", &block()).unwrap().unwrap();
                let path = disk_id
                    .path(worker.paged.as_ref().unwrap().root(), "pages")
                    .join("0.page");
                if poisoned {
                    catalog.poison();
                }

                evict(&worker, &config, stale).await;

                assert_eq!(path.exists(), poisoned);
                assert_eq!(worker.index.get(&block()).is_some(), poisoned);
                assert_eq!(!worker.lru.is_empty(), poisoned);
                assert_eq!(
                    worker.resident_bytes(),
                    if poisoned { allocated } else { 0 }
                );
                if poisoned {
                    assert_eq!(
                        worker
                            .cached_page(&block(), PageIndex(0), 16)
                            .await
                            .unwrap()
                            .unwrap(),
                        Bytes::from_static(b"data")
                    );
                } else {
                    assert!(catalog.recover("paged").unwrap().unwrap().is_empty());
                }
            }
        }
    }
}
