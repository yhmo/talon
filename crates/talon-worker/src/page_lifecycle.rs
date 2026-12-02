//! Page residency and idle age. Disk operations never run under these locks.
use crate::block_key::BlockKey;
use crate::catalog::{DiskId, Geometry};
use crate::page_access_shard::{Address, Change, Flush, JournalState, Preparation};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use talon_core::{BlockId, PageIndex};

// Match the existing two-hex-digit disk directories. This also lets checkpoint
// traversal retain only one directory's state at a time.
pub(crate) const SHARDS: usize = 256;
pub(crate) fn disk_shard(id: &BlockId) -> usize {
    let mut hash = DefaultHasher::new();
    id.hash(&mut hash);
    (hash.finish() >> 56) as usize
}
const DIRECTORY_SHARDS: usize = 256;

/// Active mutations share a gate for the exact block identity. Idle entries
/// are removed even if the last operation drops its gate under contention.
struct MutationGates {
    blocks: tokio::sync::Mutex<HashMap<BlockKey, Weak<PageMutationGate>>>,
    directories: Vec<Arc<tokio::sync::RwLock<()>>>,
}

impl MutationGates {
    async fn gate(self: &Arc<Self>, id: &BlockKey, stripe: usize) -> Arc<PageMutationGate> {
        let mut active = self.blocks.lock().await;
        if let Some(gate) = active.get(id).and_then(Weak::upgrade) {
            return gate;
        }
        let gate = Arc::new(PageMutationGate {
            owner: Arc::downgrade(self),
            id: id.clone(),
            directory: self.directories[stripe].clone(),
            block: Arc::default(),
        });
        active.insert(id.clone(), Arc::downgrade(&gate));
        gate
    }

    fn remove_idle(active: &mut HashMap<BlockKey, Weak<PageMutationGate>>, id: &BlockKey) {
        // A new operation may have replaced the expired weak entry while
        // cleanup waited. A live gate must remain registered.
        if active.get(id).is_some_and(|gate| gate.strong_count() == 0) {
            active.remove(id);
        }
    }
}

/// The directory stripe is shared with orphan cleanup. The block lock allows
/// page fills with disjoint InFlightGuards to run concurrently.
struct PageMutationGate {
    owner: Weak<MutationGates>,
    id: BlockKey,
    directory: Arc<tokio::sync::RwLock<()>>,
    block: Arc<tokio::sync::RwLock<()>>,
}

impl Drop for PageMutationGate {
    fn drop(&mut self) {
        let Some(owner) = self.owner.upgrade() else {
            return;
        };
        if let Ok(mut active) = owner.blocks.try_lock() {
            MutationGates::remove_idle(&mut active, &self.id);
            return;
        }
        // Cancellation and completion can both drop the last gate while a
        // timed GC attempt still owns I/O permits. Never wait in that drop.
        let id = self.id.clone();
        let cleanup = async move {
            MutationGates::remove_idle(&mut *owner.blocks.lock().await, &id);
        };
        if talon_uring::on_ring() {
            drop(talon_uring::spawn_local(cleanup));
        } else {
            tokio::spawn(cleanup);
        }
    }
}

pub(crate) struct PageMutationGuard {
    _block: futures::future::Either<
        tokio::sync::OwnedRwLockReadGuard<()>,
        tokio::sync::OwnedRwLockWriteGuard<()>,
    >,
    _directory: tokio::sync::OwnedRwLockReadGuard<()>,
    _gate: Arc<PageMutationGate>,
}
/// Anchored wall time: monotonic during a process, portable across restarts.
pub(crate) struct AccessClock {
    started: Instant,
    unix_ms: u64,
    #[cfg(test)]
    test_now: std::sync::atomic::AtomicU64,
}
impl AccessClock {
    pub fn new() -> Self {
        Self {
            #[cfg(test)]
            test_now: std::sync::atomic::AtomicU64::new(0),
            started: Instant::now(),
            unix_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis()
                .min(u64::MAX as u128) as u64,
        }
    }
    pub fn now(&self) -> u64 {
        #[cfg(test)]
        {
            let now = self.test_now.load(std::sync::atomic::Ordering::Relaxed);
            if now != 0 {
                return now;
            }
        }
        self.unix_ms
            .saturating_add(self.started.elapsed().as_millis().min(u64::MAX as u128) as u64)
    }
    #[cfg(test)]
    pub(crate) fn set(&self, now: u64) {
        self.test_now
            .store(now, std::sync::atomic::Ordering::Relaxed);
    }
}

// Pin counts move with these flags when the resident row is copied or moved.
// Bits 6 through 8 belong to the eviction policy.
const ONE_READER: u32 = 1 << 9;
const PINNED: u32 = (u16::MAX as u32) * ONE_READER;
const CLOSED: u32 = 1 << 1;
const ACCESSED: u32 = 1 << 2;
const DIRTY: u32 = 1 << 3;
const RETRY_SHIFT: u32 = 4;
const RETRY: u32 = 3 << RETRY_SHIFT;
const UNKNOWN: u64 = u64::MAX;
const UNTRACKED: u64 = u64::MAX - 1;

#[derive(Default)]
pub(crate) struct PageWord(pub(crate) AtomicU32);

impl Clone for PageWord {
    fn clone(&self) -> Self {
        Self(AtomicU32::new(self.load(Ordering::Relaxed)))
    }
}

impl std::ops::Deref for PageWord {
    type Target = AtomicU32;
    fn deref(&self) -> &AtomicU32 {
        &self.0
    }
}

pub(crate) struct PageAge(AtomicU64);

impl Clone for PageAge {
    fn clone(&self) -> Self {
        Self(AtomicU64::new(self.0.load(Ordering::Relaxed)))
    }
}

impl PageAge {
    pub(crate) fn unknown() -> Self {
        Self(AtomicU64::new(UNKNOWN))
    }

    pub(crate) fn tracked(&self) -> bool {
        self.0.load(Ordering::Relaxed) != UNTRACKED
    }
}

#[derive(Default)]
pub(crate) struct PageEntry {
    pub(crate) unit: crate::index::PageUnit,
    pub(crate) state: PageWord,
}

/// In-memory index fixtures use these rows. The journal-backed index borrows
/// its geometry and lifecycle state directly from the catalog.
#[derive(Default)]
pub(crate) struct PageRows {
    rows: crate::page_table::PageMap<PageEntry>,
    ages: crate::page_table::PageMap<PageAge>,
}
impl std::ops::Deref for PageRows {
    type Target = crate::page_table::PageMap<PageEntry>;

    fn deref(&self) -> &Self::Target {
        &self.rows
    }
}
impl std::ops::DerefMut for PageRows {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.rows
    }
}
impl PageRows {
    pub(crate) fn track_age(&mut self, page: u32) {
        self.ages.get_or_insert_with(page, PageAge::unknown);
    }

    pub(crate) fn track_resident_ages(&mut self) {
        for (&page, row) in self.rows.iter() {
            if row.unit.resident() {
                self.ages.get_or_insert_with(page, PageAge::unknown);
            }
        }
    }

    pub(crate) fn forget_page(&mut self, page: u32) -> u32 {
        self.ages.remove(&page);
        let row = self.rows.get_mut(&page).expect("resident page");
        std::mem::take(row.state.0.get_mut())
    }
}

#[derive(Clone, Copy)]
pub(crate) struct PageRow<'a> {
    pub state: &'a PageWord,
    pub age: Option<&'a PageAge>,
}

impl PageRow<'_> {
    fn age(self) -> Option<u64> {
        let time = self.age?.0.load(Ordering::Relaxed);
        (time < UNTRACKED).then_some(time)
    }

    fn restore(self, access: Option<u64>) {
        if let Some(age) = self.age.filter(|age| age.tracked()) {
            age.0.store(
                access.map_or(UNKNOWN, |t| t.min(UNTRACKED - 1)),
                Ordering::Relaxed,
            );
        }
    }

    fn touch(self, now: u64) -> bool {
        let Some(age) = self.age else { return false };
        let mut old = age.0.load(Ordering::Relaxed);
        let now = now.min(UNTRACKED - 1);
        while old != UNTRACKED && (old == UNKNOWN || old < now) {
            match age
                .0
                .compare_exchange_weak(old, now, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return self.state.fetch_or(DIRTY, Ordering::Relaxed) & DIRTY == 0,
                Err(actual) => old = actual,
            }
        }
        false
    }

    pub(crate) fn pinned(self) -> bool {
        self.state.load(Ordering::Relaxed) & PINNED != 0
    }

    pub(crate) fn retry_pending(self) -> bool {
        self.state.load(Ordering::Relaxed) & RETRY != 0
    }
}

pub(crate) enum PageSet<'a> {
    Catalog(&'a Geometry, Option<&'a PageAge>),
    Legacy(&'a PageRows, &'a PageTable, usize),
}

impl PageSet<'_> {
    fn disk_id(&self) -> Option<DiskId> {
        match self {
            Self::Catalog(geometry, _) => geometry.disk_id,
            Self::Legacy(..) => None,
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Catalog(geometry, _) => geometry.page_count(),
            Self::Legacy(_, _, count) => *count,
        }
    }

    fn get(&self, page: u32) -> Option<PageRow<'_>> {
        match self {
            Self::Catalog(geometry, age) => geometry.page_row(page, *age),
            Self::Legacy(rows, _, _) => {
                let row = rows.get(&page)?;
                row.unit.resident().then_some(PageRow {
                    state: &row.state,
                    age: rows.ages.get(&page),
                })
            }
        }
    }

    fn iter_from(&self, start: u32) -> impl Iterator<Item = (u32, PageRow<'_>)> {
        let (catalog, legacy) = match self {
            Self::Catalog(geometry, age) => (Some(geometry.page_rows_from(start, *age)), None),
            Self::Legacy(rows, _, _) => (
                None,
                Some(rows.range(start..).filter_map(|(&page, row)| {
                    row.unit.resident().then_some((
                        page,
                        PageRow {
                            state: &row.state,
                            age: rows.ages.get(&page),
                        },
                    ))
                })),
            ),
        };
        catalog
            .into_iter()
            .flatten()
            .chain(legacy.into_iter().flatten())
    }
}

pub(crate) type PageTable = Arc<RwLock<PageRows>>;

// A slot can be reused between batches. The catalog's durable address and
// the standalone table allocation identify an incarnation without pinning it.
#[derive(Clone)]
enum PageIncarnation {
    Catalog(Option<DiskId>),
    Legacy(Weak<RwLock<PageRows>>),
}

impl PageIncarnation {
    fn of(rows: &PageSet<'_>) -> Self {
        match rows {
            PageSet::Catalog(geometry, _) => Self::Catalog(geometry.disk_id),
            PageSet::Legacy(_, table, _) => Self::Legacy(Arc::downgrade(table)),
        }
    }

    fn matches(&self, rows: &PageSet<'_>) -> bool {
        match (self, rows) {
            (Self::Catalog(disk), PageSet::Catalog(geometry, _)) => *disk == geometry.disk_id,
            (Self::Legacy(old), PageSet::Legacy(_, table, _)) => old.as_ptr() == Arc::as_ptr(table),
            _ => false,
        }
    }
}

pub(crate) struct PageReadGuard {
    index: Arc<crate::BlockIndex>,
    slot: usize,
    ticket: u64,
    len: u32,
    accessed_at: Option<u64>,
    successful: bool,
}

impl PageReadGuard {
    fn pin(page: u32, state: &PageWord) -> Option<()> {
        match state.fetch_update(Ordering::AcqRel, Ordering::Relaxed, |flags| {
            (flags & CLOSED == 0 && flags & PINNED != PINNED).then(|| flags + ONE_READER)
        }) {
            Ok(_) => Some(()),
            Err(flags) => {
                if flags & PINNED == PINNED {
                    static REPORTED: AtomicBool = AtomicBool::new(false);
                    if !REPORTED.swap(true, Ordering::Relaxed) {
                        tracing::warn!(page, "resident page reader limit reached");
                    }
                }
                None
            }
        }
    }

    /// Pin the resident prefix while the caller holds the directory and page
    /// rows stable. The caller drops a partial guard outside those locks.
    pub(crate) fn acquire<'a, T>(
        index: &Arc<crate::BlockIndex>,
        slot: usize,
        start: u32,
        mut rows: impl Iterator<Item = (&'a PageWord, T)>,
        mut touch: impl FnMut(&PageWord, T),
    ) -> Option<Self> {
        let (first, access) = rows.next()?;
        let work = &index.page_work;
        let ticket = {
            let mut active = work.operations(slot).lock().unwrap();
            if active.get((slot, BLOCK_CLAIM)).is_some() {
                return None;
            }
            Self::pin(start, first)?;
            let ticket = work.next_identity();
            active.insert((slot, ticket), u64::from(start));
            ticket
        };
        // The directory (or standalone page table) remains borrowed until
        // the range is pinned. Other slots can use this operation stripe.
        touch(first, access);
        let mut len = 1;
        for (state, access) in rows {
            if Self::pin(start + len, state).is_none() {
                break;
            }
            touch(state, access);
            len += 1;
        }
        Some(Self {
            index: index.clone(),
            slot,
            ticket,
            len,
            accessed_at: None,
            successful: false,
        })
    }

    pub(crate) fn covers(&self, len: u32) -> bool {
        self.len == len
    }

    pub fn record_access_and_release(mut self, now: Option<u64>) {
        self.accessed_at = now;
        self.successful = true;
    }

    #[cfg(test)]
    pub fn record_access(&self, now: u64) {
        assert_eq!(self.len, 1);
        self.index.with_page_slot(self.slot, false, |id, rows| {
            let work = &self.index.page_work;
            let active = work.operations(self.slot).lock().unwrap();
            let Some(page) = active
                .get((self.slot, self.ticket))
                .map(|start| start as u32)
            else {
                return;
            };
            drop(active);
            if let Some(row) = rows.get(page) {
                let changed = row.touch(now);
                let flags = row
                    .state
                    .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |flags| {
                        Some((flags & !RETRY) | ACCESSED)
                    })
                    .unwrap();
                if changed {
                    work.mark(id, self.slot, now);
                }
                if flags & RETRY != 0 {
                    work.cancel_retry(self.slot, page);
                }
            }
        });
    }
}

impl Drop for PageReadGuard {
    fn drop(&mut self) {
        self.index.with_page_slot(self.slot, false, |id, rows| {
            let work = &self.index.page_work;
            let start = work
                .operations(self.slot)
                .lock()
                .unwrap()
                .remove((self.slot, self.ticket));
            let Some(start) = start.map(|start| start as u32) else {
                // A detached block may already have reused this slot.
                return;
            };
            let mut changed_age = false;
            let mut release = |page, row: PageRow<'_>| {
                if self.successful {
                    changed_age |= self.accessed_at.is_some_and(|now| row.touch(now));
                    let flags = row
                        .state
                        .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |flags| {
                            debug_assert!(flags & PINNED != 0);
                            Some(((flags - ONE_READER) & !RETRY) | ACCESSED)
                        })
                        .unwrap();
                    if flags & RETRY != 0 {
                        work.cancel_retry(self.slot, page);
                    }
                } else {
                    let flags = row.state.fetch_sub(ONE_READER, Ordering::Release);
                    debug_assert!(flags & PINNED != 0);
                }
            };
            if self.len == 1 {
                if let Some(row) = rows.get(start) {
                    release(start, row);
                }
            } else {
                for (page, row) in rows.iter_from(start) {
                    if page - start >= self.len {
                        break;
                    }
                    release(page, row);
                }
            }
            if changed_age {
                work.mark(id, self.slot, self.accessed_at.unwrap());
            }
        });
    }
}

fn retry(flags: u32) -> Option<usize> {
    let value = (flags & RETRY) >> RETRY_SHIFT;
    (value != 0).then(|| value as usize - 1)
}

pub(crate) fn expired(last: Option<u64>, now: u64, tti: u64) -> bool {
    last.map_or(true, |last| now.saturating_sub(last) > tti)
}

/// A lookup key and the mutation gate pool. Creating this value does not
/// publish an index row. Only async mutations allocate a gate.
#[derive(Clone)]
pub(crate) struct PagedMutation {
    pub id: BlockKey,
    index: Arc<crate::BlockIndex>,
    gates: Arc<MutationGates>,
}

impl PagedMutation {
    async fn gate(&self) -> Arc<PageMutationGate> {
        let mut hash = DefaultHasher::new();
        self.id.hash(&mut hash);
        self.gates
            .gate(&self.id, hash.finish() as usize % DIRECTORY_SHARDS)
            .await
    }

    pub async fn lock(&self) -> PageMutationGuard {
        let gate = self.gate().await;
        let directory = gate.directory.clone().read_owned().await;
        let block = futures::future::Either::Right(gate.block.clone().write_owned().await);
        PageMutationGuard {
            _block: block,
            _directory: directory,
            _gate: gate,
        }
    }

    pub async fn lock_page_fill(&self) -> PageMutationGuard {
        let gate = self.gate().await;
        let directory = gate.directory.clone().read_owned().await;
        let block = futures::future::Either::Left(gate.block.clone().read_owned().await);
        PageMutationGuard {
            _block: block,
            _directory: directory,
            _gate: gate,
        }
    }

    pub fn has_pages(&self) -> bool {
        self.index
            .with_pages(&self.id, false, |_, rows| {
                rows.iter_from(0).next().is_some()
            })
            .unwrap_or(false)
    }

    pub fn cleanup_finished(&self) {
        self.index.with_pages(&self.id, true, |slot, _| {
            self.index.page_work.clear_pending(slot)
        });
    }

    #[cfg(test)]
    pub fn page_keys(&self) -> Vec<u32> {
        self.index
            .with_pages(&self.id, false, |_, rows| {
                rows.iter_from(0).map(|(page, _)| page).collect()
            })
            .unwrap_or_default()
    }

    pub fn restore_ages(&self, records: &BTreeMap<u32, u64>) -> (u64, u64) {
        self.index
            .with_pages(&self.id, true, |_, rows| {
                let mut resident = 0;
                let mut missing = 0;
                for (page, row) in rows.iter_from(0) {
                    let access = records.get(&page).copied();
                    row.restore(access);
                    resident += 1;
                    missing += u64::from(access.is_none());
                }
                (resident, missing)
            })
            .unwrap_or_default()
    }

    /// A fill preserves any newer read age recorded after the durable row
    /// became visible. Startup restores the age before serving reads.
    pub fn register(&self, page: PageIndex, access: Option<u64>, now: u64, fill: bool) {
        self.index.with_pages(&self.id, true, |slot, rows| {
            let Some(row) = rows.get(page.0) else { return };
            if fill {
                if access.is_some_and(|access| row.touch(access)) {
                    self.index.page_work.mark(&self.id, slot, now);
                }
                let state = row.state.load(Ordering::Relaxed);
                row.state
                    .store((state & !RETRY) | ACCESSED, Ordering::Release);
                if state & RETRY != 0 {
                    self.index.page_work.cancel_retry(slot, page.0);
                }
            } else {
                row.restore(access);
            }
        });
    }

    #[cfg(test)]
    pub fn register_fixture(&self, page: PageIndex, access: Option<u64>, now: u64, fill: bool) {
        let id = self.id.materialize();
        self.index
            .init_paged(id.clone(), 1, u64::from(id.block_size));
        self.index.mark_page_allocated(&id, page, 0);
        self.register(page, access, now, fill);
    }

    pub fn acquire(&self, page: PageIndex) -> Option<PageReadGuard> {
        self.index.with_pages(&self.id, false, |slot, rows| {
            let row = rows.get(page.0)?;
            PageReadGuard::acquire(
                &self.index,
                slot,
                page.0,
                std::iter::once((row.state, ())),
                |_, ()| {},
            )
        })?
    }

    pub fn candidate(&self, page: PageIndex) -> Option<GcCandidate> {
        self.index.with_pages(&self.id, false, |slot, rows| {
            let row = rows.get(page.0)?;
            let flags = row.state.load(Ordering::Acquire);
            self.select(slot, page.0, row.state, 0, flags)
        })?
    }

    fn select(
        &self,
        slot: usize,
        page: u32,
        state: &PageWord,
        reason: usize,
        flags: u32,
    ) -> Option<GcCandidate> {
        if flags & (CLOSED | PINNED) != 0 {
            return None;
        }
        let work = &self.index.page_work;
        let mut active = work.operations(slot).lock().unwrap();
        if active.get((slot, BLOCK_CLAIM)).is_some() {
            return None;
        }
        state
            .compare_exchange(
                flags,
                flags & !ACCESSED,
                Ordering::AcqRel,
                Ordering::Relaxed,
            )
            .ok()?;
        let identity = work.next_identity();
        active.insert((slot, u64::from(page)), identity);
        Some(GcCandidate {
            block: self.clone(),
            page: PageIndex(page),
            lease: Arc::new(PageSelection {
                work: work.clone(),
                slot,
                page,
                identity,
            }),
            reason,
        })
    }

    pub fn claim(&self, c: &GcCandidate, now: u64, tti: Option<u64>) -> bool {
        let work = &self.index.page_work;
        if !Arc::ptr_eq(work, &c.lease.work) {
            return false;
        }
        self.index
            .with_pages(&self.id, false, |slot, rows| {
                let Some(row) = rows.get(c.page.0) else {
                    return false;
                };
                let mut active = work.operations(slot).lock().unwrap();
                let flags = row.state.load(Ordering::Acquire);
                if active.get((slot, BLOCK_CLAIM)).is_some()
                    || !c.lease.current(&active, slot)
                    || flags & (CLOSED | PINNED | ACCESSED) != 0
                    || tti.is_some_and(|tti| !expired(row.age(), now, tti))
                {
                    return false;
                }
                if row
                    .state
                    .compare_exchange(flags, flags | CLOSED, Ordering::AcqRel, Ordering::Relaxed)
                    .is_err()
                {
                    return false;
                }
                active.remove((slot, u64::from(c.page.0)));
                active.insert(
                    (slot, FIRST_CLOSED_PAGE + u64::from(c.page.0)),
                    c.lease.identity,
                );
                true
            })
            .unwrap_or(false)
    }

    pub fn abort(&self, c: &GcCandidate, reason: usize) {
        let work = &self.index.page_work;
        if !Arc::ptr_eq(work, &c.lease.work) {
            return;
        }
        self.index.with_pages(&self.id, true, |slot, rows| {
            let Some(row) = rows.get(c.page.0) else {
                return;
            };
            let mut active = work.operations(slot).lock().unwrap();
            let key = (slot, FIRST_CLOSED_PAGE + u64::from(c.page.0));
            if slot == c.lease.slot && active.get(key) == Some(c.lease.identity) {
                row.state
                    .fetch_update(Ordering::Release, Ordering::Relaxed, |flags| {
                        Some((flags & !(CLOSED | RETRY)) | ((reason as u32 + 1) << RETRY_SHIFT))
                    })
                    .unwrap();
                active.remove(key);
                active.insert((slot, u64::from(c.page.0)), c.lease.identity);
                drop(active);
                work.schedule_retry(slot, c.page.0);
            }
        });
    }

    pub fn claim_all_pages(&self) -> Option<BlockPageClaim> {
        let mut claim = BlockPageClaim::new(self.index.page_work.clone());
        // The exclusive directory (standalone: page table) borrow serializes
        // this check with complete range pin and release, while the stripe
        // separates pending GC selections from reads and claimed deletions.
        let valid = self.index.with_pages(&self.id, true, |slot, rows| {
            claim.acquire(slot, rows.len(), false).is_some()
        });
        valid.unwrap_or(true).then_some(claim)
    }

    pub(crate) fn try_claim_catalog_ownership(
        &self,
        candidate: &crate::eviction::StaleBlockCandidate,
    ) -> Option<(BlockPageClaim, u64)> {
        let mut claim = BlockPageClaim::new(self.index.page_work.clone());
        let bytes = self
            .index
            .try_claim_catalog_ownership(candidate, |slot, len| claim.acquire(slot, len, true))?;
        Some((claim, bytes))
    }

    #[cfg(test)]
    pub fn last_access(&self, page: u32) -> Option<u64> {
        self.index
            .with_pages(&self.id, false, |_, rows| rows.get(page)?.age())?
    }

    #[cfg(test)]
    pub fn dirty(&self) -> Option<u64> {
        self.index.with_pages(&self.id, false, |slot, _| {
            self.index
                .page_work
                .shard(disk_shard_key(&self.id))
                .lock()
                .unwrap()
                .get(slot)
                .map(|group| group.oldest)
        })?
    }

    #[cfg(test)]
    pub fn hold_rows(&self) -> PageTable {
        self.index.legacy_pages(&self.id).unwrap()
    }
}

pub(crate) struct BlockPageClaim {
    work: Arc<PageWork>,
    operation: Option<(usize, u64)>,
    len: usize,
}
impl BlockPageClaim {
    fn new(work: Arc<PageWork>) -> Self {
        Self {
            work,
            operation: None,
            len: 0,
        }
    }

    fn acquire(&mut self, slot: usize, len: usize, nonblocking: bool) -> Option<()> {
        let operations = self.work.operations(slot);
        let mut active = if nonblocking {
            crate::runtime::uncontended(operations.try_lock())?
        } else {
            operations.lock().unwrap()
        };
        if active.blocks_claim(slot) {
            return None;
        }
        let identity = self.work.next_identity();
        active.insert((slot, BLOCK_CLAIM), identity);
        self.operation = Some((slot, identity));
        self.len = len;
        Some(())
    }

    pub fn len(&self) -> usize {
        self.len
    }
}
impl Drop for BlockPageClaim {
    fn drop(&mut self) {
        if let Some((slot, identity)) = self.operation {
            let mut active = self.work.operations(slot).lock().unwrap();
            #[cfg(test)]
            {
                let barrier = self.work.block_claim_drop_barrier.lock().unwrap().take();
                if let Some((dropping, resume)) = barrier {
                    let _ = dropping.send(());
                    let _ = resume.recv();
                }
            }
            if active.get((slot, BLOCK_CLAIM)) == Some(identity) {
                active.remove((slot, BLOCK_CLAIM));
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct GcCandidate {
    pub block: PagedMutation,
    pub page: PageIndex,
    lease: Arc<PageSelection>,
    pub reason: usize,
}

const OPERATION_SHARDS: usize = 64;
// Each slot orders pending selections before operations that block a whole
// claim. Page keys store a selection identity, read tickets store their start
// page, and the last key stores the whole-block claim's identity.
const FIRST_CLOSED_PAGE: u64 = 1 << 32;
const FIRST_READ_TICKET: u64 = 2 << 32;
const BLOCK_CLAIM: u64 = u64::MAX;
type OperationKey = (usize, u64);

// One operation fits in a stripe without allocating a tree.
#[derive(Default)]
enum ActivePages {
    #[default]
    Empty,
    One(OperationKey, u64),
    Tree(BTreeMap<OperationKey, u64>),
}

impl ActivePages {
    fn insert(&mut self, key: OperationKey, value: u64) {
        match self {
            Self::Empty => *self = Self::One(key, value),
            Self::One(current, old) if *current == key => *old = value,
            Self::One(current, old) => {
                *self = Self::Tree(BTreeMap::from([(*current, *old), (key, value)]));
            }
            Self::Tree(tree) => {
                tree.insert(key, value);
            }
        }
    }

    fn get(&self, key: OperationKey) -> Option<u64> {
        match self {
            Self::One(current, value) if *current == key => Some(*value),
            Self::Tree(tree) => tree.get(&key).copied(),
            _ => None,
        }
    }

    fn remove(&mut self, key: OperationKey) -> Option<u64> {
        match self {
            Self::One(current, value) if *current == key => {
                let value = *value;
                *self = Self::Empty;
                Some(value)
            }
            Self::Tree(tree) => {
                let removed = tree.remove(&key);
                if tree.is_empty() {
                    *self = Self::Empty;
                }
                removed
            }
            _ => None,
        }
    }

    fn blocks_claim(&self, slot: usize) -> bool {
        match self {
            Self::One((current, key), _) => *current == slot && *key >= FIRST_CLOSED_PAGE,
            Self::Tree(tree) => tree
                .range((slot, FIRST_CLOSED_PAGE)..=(slot, BLOCK_CLAIM))
                .next()
                .is_some(),
            Self::Empty => false,
        }
    }

    fn remove_selection(&mut self, slot: usize, page: u32) {
        if self.remove((slot, u64::from(page))).is_none() {
            self.remove((slot, FIRST_CLOSED_PAGE + u64::from(page)));
        }
    }

    fn invalidate_legacy_page(&mut self, slot: usize, page: u32, pinned: bool) {
        self.remove_selection(slot, page);
        if !pinned {
            return;
        }
        // Standalone readers use one ticket per page because public
        // clear_page may forcibly retire that page while others stay pinned.
        let retired = |&(current, key): &OperationKey, &start: &u64| {
            current == slot
                && (FIRST_READ_TICKET..BLOCK_CLAIM).contains(&key)
                && start == u64::from(page)
        };
        match self {
            Self::One(key, start) if retired(key, start) => *self = Self::Empty,
            Self::Tree(tree) => {
                tree.retain(|key, start| !retired(key, start));
                if tree.is_empty() {
                    *self = Self::Empty;
                }
            }
            _ => {}
        }
    }

    fn invalidate_block(&mut self, slot: usize) {
        match self {
            Self::One((current, _), _) if *current == slot => *self = Self::Empty,
            Self::Tree(tree) => {
                while let Some((&key, _)) = tree.range((slot, 0)..=(slot, BLOCK_CLAIM)).next() {
                    tree.remove(&key);
                }
                if tree.is_empty() {
                    *self = Self::Empty;
                }
            }
            _ => {}
        }
    }
}

struct PageSelection {
    work: Arc<PageWork>,
    slot: usize,
    page: u32,
    identity: u64,
}

impl PageSelection {
    fn current(&self, active: &ActivePages, slot: usize) -> bool {
        self.slot == slot && active.get((slot, u64::from(self.page))) == Some(self.identity)
    }
}

impl Drop for PageSelection {
    fn drop(&mut self) {
        let mut active = self.work.operations(self.slot).lock().unwrap();
        if self.current(&active, self.slot) {
            active.remove((self.slot, u64::from(self.page)));
        }
    }
}

#[derive(Default)]
struct Pending {
    cleanup: bool,
    retries: BTreeSet<u32>,
}

// One record covers 64 directory slots. Clean resident blocks own no
// checkpoint or retry records. Oldest is conservative within a dirty group.
struct DirtyGroup {
    slots: u64,
    oldest: u64,
    version: u64,
}

const MAX_TOMBSTONES: usize = 8192;

#[derive(Clone, Copy)]
pub(crate) struct Removal {
    pub address: Address,
    pub page: Option<u32>,
    since: Instant,
}

#[derive(Default)]
struct RemovalRevisions {
    latest: u64,
    covered_through: u64,
}

#[derive(Default)]
struct AddressRemovals {
    whole: RemovalRevisions,
    pages: HashMap<u32, RemovalRevisions>,
    deferred_at: u64,
}

impl AddressRemovals {
    fn record(&mut self, page: Option<u32>, revision: u64) {
        let scoped = match page {
            Some(page) => self.pages.entry(page).or_default(),
            None => &mut self.whole,
        };
        scoped.latest = revision;
    }

    fn retire_prefix(&mut self, page: Option<u32>, revision: u64) {
        match page {
            Some(page) => {
                if self.pages[&page].latest == revision {
                    self.pages.remove(&page);
                }
            }
            None if self.whole.latest == revision => self.whole.latest = 0,
            None => {}
        }
    }

    fn covers(&self, page: Option<u32>, revision: u64) -> bool {
        match page {
            Some(page) => {
                revision <= self.whole.covered_through
                    || revision <= self.pages[&page].covered_through
            }
            None => revision <= self.whole.covered_through,
        }
    }
}

#[derive(Default)]
struct CheckpointShard {
    dirty: BTreeMap<usize, DirtyGroup>,
    version: u64,
    membership: u64,
    removed: BTreeMap<u64, Removal>,
    removals_by_address: HashMap<Address, AddressRemovals>,
    repair: Option<(u64, Instant)>,
    #[cfg(test)]
    snapshot_removal_lookups: (usize, usize),
}
impl CheckpointShard {
    fn mark(&mut self, slot: usize, now: u64) {
        self.version += 1;
        let mask = 1 << (slot % 64);
        let group = self.dirty.entry(slot / 64).or_insert(DirtyGroup {
            slots: 0,
            oldest: now,
            version: 0,
        });
        group.slots |= mask;
        group.oldest = group.oldest.min(now);
        group.version = self.version;
    }

    fn get(&self, slot: usize) -> Option<&DirtyGroup> {
        let mask = 1 << (slot % 64);
        let group = self.dirty.get(&(slot / 64))?;
        (group.slots & mask != 0).then_some(group)
    }

    fn clear(&mut self, slot: usize) {
        let mask = 1 << (slot % 64);
        if let Some(group) = self.dirty.get_mut(&(slot / 64)) {
            group.slots &= !mask;
            if group.slots == 0 {
                self.dirty.remove(&(slot / 64));
                if self.dirty.is_empty() {
                    self.dirty.clear();
                }
            }
        }
    }

    fn next_dirty(&self, start: usize, ceiling: usize) -> Option<usize> {
        if start >= ceiling {
            return None;
        }
        let group_start = start / 64;
        let slot = self
            .dirty
            .range(group_start..)
            .find_map(|(&group, dirty)| {
                let slots = if group == group_start {
                    dirty.slots & (u64::MAX << (start % 64))
                } else {
                    dirty.slots
                };
                (slots != 0).then(|| group * 64 + slots.trailing_zeros() as usize)
            })?;
        (slot < ceiling).then_some(slot)
    }

    fn removed(&mut self, address: Address, page: Option<u32>) {
        self.membership += 1;
        let since = Instant::now();
        if self.removed.len() >= MAX_TOMBSTONES {
            // A rebuild now owns this backlog. Keep room to track removals
            // made after the next snapshot cut.
            Self::require_repair(&mut self.repair, &self.removed, self.membership);
            self.removed.clear();
            self.removals_by_address.clear();
        } else {
            self.removals_by_address
                .entry(address)
                .or_default()
                .record(page, self.membership);
            self.removed.insert(
                self.membership,
                Removal {
                    address,
                    page,
                    since,
                },
            );
        }
    }

    fn require_repair(
        repair: &mut Option<(u64, Instant)>,
        removed: &BTreeMap<u64, Removal>,
        membership: u64,
    ) {
        if let Some((revision, _)) = repair {
            *revision = (*revision).max(membership);
        } else {
            let since = removed
                .first_key_value()
                .map_or_else(Instant::now, |(_, first)| first.since);
            *repair = Some((membership, since));
        }
    }

    fn keep_scheduled(&mut self, slot: usize) {
        if let Some(oldest) = self.get(slot).map(|group| group.oldest) {
            self.mark(slot, oldest);
        }
    }

    fn retire_removals(&mut self, through: u64) {
        while self
            .removed
            .first_key_value()
            .is_some_and(|(&revision, _)| revision <= through)
        {
            let (revision, removal) = self.removed.pop_first().unwrap();
            let scoped = self.removals_by_address.get_mut(&removal.address).unwrap();
            scoped.retire_prefix(removal.page, revision);
            if scoped.whole.latest == 0 && scoped.pages.is_empty() {
                self.removals_by_address.remove(&removal.address);
            }
        }
        if self.removed.is_empty() {
            self.removals_by_address = HashMap::new();
        }
    }

    fn verify_snapshot_cut(&self, membership: u64) -> std::io::Result<()> {
        if self
            .repair
            .is_some_and(|(revision, _)| revision > membership)
        {
            return Err(std::io::ErrorKind::Interrupted.into());
        }
        Ok(())
    }

    fn retire_snapshot_removals(&mut self, membership: u64) {
        // Coverage from abandoned attempts is at or below this cut.
        let old = std::mem::take(&mut self.removals_by_address);
        self.removed.retain(|&revision, removal| {
            if revision <= membership || old[&removal.address].covers(removal.page, revision) {
                return false;
            }
            self.removals_by_address
                .entry(removal.address)
                .or_default()
                .record(removal.page, revision);
            true
        });
    }

    fn cut(&self, ceiling: usize) -> CheckpointCut {
        CheckpointCut {
            ceiling,
            membership: self.membership,
            version: self.version,
            snapshot_required: self.repair.is_some(),
            dirty: self.repair.is_some() || !self.removed.is_empty() || !self.dirty.is_empty(),
        }
    }
}

pub(crate) struct PageWork {
    track_access: AtomicBool,
    next_identity: AtomicU64,
    active: OnceLock<Box<[Mutex<ActivePages>; OPERATION_SHARDS]>>,
    shards: OnceLock<Box<[Mutex<CheckpointShard>; SHARDS]>>,
    pending: Mutex<BTreeMap<usize, Pending>>,
    has_pending: AtomicBool,
    #[cfg(test)]
    block_claim_drop_barrier: Mutex<Option<BlockClaimDropBarrier>>,
}

#[cfg(test)]
type BlockClaimDropBarrier = (
    tokio::sync::oneshot::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);

impl Default for PageWork {
    fn default() -> Self {
        Self {
            track_access: AtomicBool::new(false),
            next_identity: AtomicU64::new(FIRST_READ_TICKET),
            active: OnceLock::new(),
            shards: OnceLock::new(),
            pending: Mutex::default(),
            has_pending: AtomicBool::new(false),
            #[cfg(test)]
            block_claim_drop_barrier: Mutex::default(),
        }
    }
}
impl PageWork {
    pub(crate) fn tracking(&self) -> bool {
        self.track_access.load(Ordering::Acquire)
    }

    pub(crate) fn enable_tracking(&self) {
        self.shards
            .get_or_init(|| Box::new(std::array::from_fn(|_| Mutex::default())));
        self.track_access.store(true, Ordering::Release);
    }

    fn shard(&self, shard: usize) -> &Mutex<CheckpointShard> {
        &self.shards.get().expect("access tracking configured")[shard]
    }

    fn next_identity(&self) -> u64 {
        self.next_identity
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |old| {
                old.checked_add(1)
            })
            .expect("page identity exhausted")
    }

    fn operations(&self, slot: usize) -> &Mutex<ActivePages> {
        &self
            .active
            .get_or_init(|| Box::new(std::array::from_fn(|_| Mutex::default())))
            [slot % OPERATION_SHARDS]
    }

    #[cfg(test)]
    pub(crate) fn pause_next_block_claim_drop(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (dropping, wait_for_drop) = tokio::sync::oneshot::channel();
        let (resume, wait_for_resume) = std::sync::mpsc::channel();
        *self.block_claim_drop_barrier.lock().unwrap() = Some((dropping, wait_for_resume));
        (wait_for_drop, resume)
    }

    #[cfg(test)]
    pub(crate) fn operation_counts(&self, slot: usize) -> (usize, usize) {
        let mut pages = 0;
        let mut blocks = 0;
        let mut count = |key| {
            if key == BLOCK_CLAIM {
                blocks += 1;
            } else if key < FIRST_READ_TICKET {
                pages += 1;
            }
        };
        match &*self.operations(slot).lock().unwrap() {
            ActivePages::One((current, key), _) if *current == slot => count(*key),
            ActivePages::Tree(tree) => {
                for (&(_, key), _) in tree.range((slot, 0)..=(slot, BLOCK_CLAIM)) {
                    count(key);
                }
            }
            _ => {}
        }
        (blocks, pages)
    }

    pub(crate) fn remove_selection(&self, slot: usize, page: u32) {
        if let Some(shards) = self.active.get() {
            shards[slot % OPERATION_SHARDS]
                .lock()
                .unwrap()
                .remove_selection(slot, page);
        }
    }

    fn invalidate_block(&self, slot: usize) {
        if let Some(shards) = self.active.get() {
            shards[slot % OPERATION_SHARDS]
                .lock()
                .unwrap()
                .invalidate_block(slot);
        }
    }

    pub(crate) fn mark(&self, id: &BlockKey, slot: usize, now: u64) {
        if self.tracking() {
            self.shard(disk_shard_key(id))
                .lock()
                .unwrap()
                .mark(slot, now);
        }
    }

    fn schedule_retry(&self, slot: usize, page: u32) {
        let mut pending = self.pending.lock().unwrap();
        pending.entry(slot).or_default().retries.insert(page);
        self.has_pending.store(true, Ordering::Relaxed);
    }

    pub(crate) fn cancel_retry(&self, slot: usize, page: u32) {
        let mut pending = self.pending.lock().unwrap();
        if let Some(work) = pending.get_mut(&slot) {
            work.retries.remove(&page);
            if work.retries.is_empty() && !work.cleanup {
                pending.remove(&slot);
                self.has_pending
                    .store(!pending.is_empty(), Ordering::Relaxed);
            }
        }
    }

    fn clear_pending(&self, slot: usize) {
        if self.has_pending.load(Ordering::Relaxed) {
            let mut pending = self.pending.lock().unwrap();
            pending.remove(&slot);
            self.has_pending
                .store(!pending.is_empty(), Ordering::Relaxed);
        }
    }

    pub(crate) fn added_page(&self, slot: usize, attached: &AtomicBool) {
        if !self.has_pending.load(Ordering::Relaxed) {
            return;
        }
        let mut pending = self.pending.lock().unwrap();
        if !attached.load(Ordering::Relaxed) {
            return;
        }
        if pending.get(&slot).is_some_and(|work| work.cleanup) {
            pending.remove(&slot);
            self.has_pending
                .store(!pending.is_empty(), Ordering::Relaxed);
        }
    }

    pub(crate) fn record_page_removal(&self, id: &BlockKey, disk_id: Option<DiskId>, page: u32) {
        if self.tracking() {
            self.shard(disk_shard_key(id))
                .lock()
                .unwrap()
                .removed(Address::of(disk_id, id), Some(page));
        }
    }

    pub(crate) fn removed_page(
        &self,
        id: &BlockKey,
        slot: usize,
        page: u32,
        empty: bool,
        flags: u32,
        attached: &AtomicBool,
    ) {
        if let Some(shards) = self.active.get() {
            shards[slot % OPERATION_SHARDS]
                .lock()
                .unwrap()
                .invalidate_legacy_page(slot, page, flags & PINNED != 0);
        }
        let retry = flags & RETRY != 0;
        if !retry && !empty && !self.tracking() {
            return;
        }
        let mut pending = self.pending.lock().unwrap();
        if !attached.load(Ordering::Relaxed) {
            return;
        }
        if retry || empty {
            if empty {
                pending.insert(
                    slot,
                    Pending {
                        cleanup: true,
                        retries: BTreeSet::new(),
                    },
                );
            } else if let Some(work) = pending.get_mut(&slot) {
                work.retries.remove(&page);
                if work.retries.is_empty() {
                    pending.remove(&slot);
                }
            }
            self.has_pending
                .store(!pending.is_empty(), Ordering::Relaxed);
        }
        if empty && self.tracking() {
            let mut work = self.shard(disk_shard_key(id)).lock().unwrap();
            work.clear(slot);
            work.removed(Address::of(None, id), None);
        } else {
            self.record_page_removal(id, None, page);
        }
    }

    pub(crate) fn detached(
        &self,
        id: &BlockKey,
        slot: usize,
        attached: Option<&AtomicBool>,
        disk_id: Option<DiskId>,
    ) {
        // Writers can retain an old entry without holding the directory.
        // Serialize their work publication with this slot's detachment.
        let mut pending = self.pending.lock().unwrap();
        if let Some(attached) = attached {
            attached.store(false, Ordering::Release);
        }
        self.invalidate_block(slot);
        pending.remove(&slot);
        self.has_pending
            .store(!pending.is_empty(), Ordering::Relaxed);
        if self.tracking() {
            let mut work = self.shard(disk_shard_key(id)).lock().unwrap();
            work.clear(slot);
            // An empty table may have a removal snapshot in flight. Its
            // tombstone must survive even if that snapshot ultimately fails.
            work.removed(Address::of(disk_id, id), None);
        }
    }

    pub(crate) fn reset(&self) {
        self.track_access.store(false, Ordering::Relaxed);
        for shard in self
            .active
            .get()
            .into_iter()
            .flat_map(|shards| shards.iter())
        {
            *shard.lock().unwrap() = ActivePages::default();
        }
        for shard in self
            .shards
            .get()
            .into_iter()
            .flat_map(|shards| shards.iter())
        {
            *shard.lock().unwrap() = CheckpointShard::default();
        }
        self.pending.lock().unwrap().clear();
        self.has_pending.store(false, Ordering::Relaxed);
    }
}

#[derive(Default)]
pub(crate) struct ScanCursor {
    slot: usize,
    page: u64,
    ceiling: Option<usize>,
    scan_seconds: f64,
    scan_retries: usize,
}
impl ScanCursor {
    pub fn record_batch(
        &mut self,
        seconds: f64,
        retries: usize,
        complete: bool,
    ) -> Option<(f64, usize)> {
        self.scan_seconds += seconds;
        self.scan_retries += retries;
        complete.then(|| {
            (
                std::mem::take(&mut self.scan_seconds),
                std::mem::take(&mut self.scan_retries),
            )
        })
    }
}

#[derive(Default)]
pub(crate) struct ScanReport {
    pub checked: usize,
    pub completed: bool,
    pub retries: usize,
    pub empty: Vec<PagedMutation>,
}

pub(crate) struct PageLifecycle {
    index: Arc<crate::BlockIndex>,
    gates: Arc<MutationGates>,
    checkpoints: Vec<Arc<tokio::sync::Mutex<JournalState>>>,
    // Append failure is published under the journal gate, independently of
    // lifecycle locks that a final flush may only try to acquire.
    invalidated_journals: [arc_swap::ArcSwapOption<Instant>; SHARDS],
    #[cfg(test)]
    pub replay_row_lookups: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    checkpoint_inventory_work: [std::sync::atomic::AtomicUsize; 2],
    #[cfg(test)]
    inventory_probe: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
}

#[derive(Default)]
pub(crate) struct ReplayedAges {
    restored: HashSet<u32>,
    invalid: HashSet<u32>,
}

impl ReplayedAges {
    pub fn has_invalid(&self) -> bool {
        !self.invalid.is_empty()
    }
}

fn disk_shard_key(id: &BlockKey) -> usize {
    let mut hash = DefaultHasher::new();
    id.hash(&mut hash);
    (hash.finish() >> 56) as usize
}

impl PageLifecycle {
    #[cfg(test)]
    pub fn new() -> Self {
        Self::with_index(Arc::new(crate::BlockIndex::new()), true)
    }

    pub fn with_index(index: Arc<crate::BlockIndex>, track_access: bool) -> Self {
        if track_access {
            index.enable_page_ages();
        }
        Self {
            index,
            checkpoints: (0..SHARDS).map(|_| Arc::default()).collect(),
            invalidated_journals: std::array::from_fn(|_| Default::default()),
            #[cfg(test)]
            replay_row_lookups: Default::default(),
            #[cfg(test)]
            checkpoint_inventory_work: Default::default(),
            #[cfg(test)]
            inventory_probe: Mutex::default(),
            gates: Arc::new(MutationGates {
                blocks: tokio::sync::Mutex::default(),
                directories: (0..DIRECTORY_SHARDS).map(|_| Arc::default()).collect(),
            }),
        }
    }

    /// Startup, before durable ages are restored and reads can begin.
    pub fn enable_access_tracking(&self) {
        self.index.enable_page_ages();
    }

    pub fn tracks_access(&self) -> bool {
        self.index.page_work.tracking()
    }

    pub fn directory_gate(&self, digest: u64) -> Arc<tokio::sync::RwLock<()>> {
        self.gates.directories[digest as usize % DIRECTORY_SHARDS].clone()
    }

    #[cfg(test)]
    pub(crate) fn under_mutation_registry(&self, f: impl FnOnce()) {
        let _registry = self.gates.blocks.blocking_lock();
        f();
    }

    pub fn block(&self, id: &BlockId) -> PagedMutation {
        self.mutation(
            self.index
                .canonical_key(id)
                .unwrap_or_else(|| BlockKey::new(id)),
        )
    }

    pub(crate) fn mutation(&self, id: BlockKey) -> PagedMutation {
        PagedMutation {
            id,
            index: self.index.clone(),
            gates: self.gates.clone(),
        }
    }

    #[cfg(test)]
    pub fn get(&self, id: &BlockId) -> Option<PagedMutation> {
        let block = self.block(id);
        self.index.with_pages(id, false, |_, _| ())?;
        Some(block)
    }

    pub fn scan(
        &self,
        cursor: &mut ScanCursor,
        limit: usize,
        now: u64,
        tti: Option<u64>,
        delete_limit: usize,
    ) -> (Vec<GcCandidate>, ScanReport) {
        let mut out = Vec::new();
        let mut report = ScanReport::default();
        let ceiling = *cursor
            .ceiling
            .get_or_insert_with(|| self.index.policy_scan_ceiling());
        let mut work = 0;
        while work < limit && out.len() + report.empty.len() < delete_limit {
            let start_slot = cursor.slot;
            let mut examined = 0;
            let budget = (limit - work).min(64);
            let mut inspect_slot = |slot, id: &BlockKey, rows: PageSet<'_>| {
                if slot != start_slot {
                    cursor.page = 0;
                }
                let (cleanup, retries) = {
                    let pending = self.index.page_work.pending.lock().unwrap();
                    pending.get(&slot).map_or((false, Vec::new()), |pending| {
                        let retries = if tti.is_none() {
                            u32::try_from(cursor.page).ok().map_or(Vec::new(), |start| {
                                pending
                                    .retries
                                    .range(start..)
                                    .copied()
                                    .take(budget + 1)
                                    .collect()
                            })
                        } else {
                            Vec::new()
                        };
                        (pending.cleanup, retries)
                    })
                };
                if cleanup {
                    report.empty.push(self.mutation(id.clone()));
                    return false;
                }
                let Ok(start) = u32::try_from(cursor.page) else {
                    return false;
                };
                let inspect = |(page, row): (u32, PageRow<'_>)| {
                    examined += 1;
                    cursor.page = u64::from(page) + 1;
                    report.checked += 1;
                    let flags = row.state.load(Ordering::Acquire);
                    let retry = retry(flags);
                    report.retries += usize::from(retry.is_some());
                    let idle = tti.is_some_and(|tti| expired(row.age(), now, tti));
                    let retryable = retry.is_some_and(|reason| reason != 0 || tti.is_some());
                    if (idle || retryable) && flags & (CLOSED | PINNED) == 0 {
                        let block = self.mutation(id.clone());
                        if let Some(candidate) = block.select(
                            slot,
                            page,
                            row.state,
                            if idle { 0 } else { retry.unwrap() },
                            flags,
                        ) {
                            out.push(candidate);
                        }
                    }
                    out.len() + report.empty.len() < delete_limit
                };
                let pages = rows.iter_from(start);
                fn scan_pages<'a>(
                    mut pages: impl Iterator<Item = (u32, PageRow<'a>)>,
                    budget: usize,
                    mut inspect: impl FnMut((u32, PageRow<'a>)) -> bool,
                ) -> bool {
                    for _ in 0..budget {
                        let Some(page) = pages.next() else {
                            return false;
                        };
                        if !inspect(page) {
                            return true;
                        }
                    }
                    pages.next().is_some()
                }
                if tti.is_some() {
                    scan_pages(pages, budget, inspect)
                } else {
                    scan_pages(
                        retries
                            .into_iter()
                            .filter_map(|page| Some((page, rows.get(page)?))),
                        budget,
                        inspect,
                    )
                }
            };
            let scanned = if tti.is_some() {
                self.index.scan_page_slot(start_slot..ceiling, inspect_slot)
            } else if start_slot < ceiling {
                let slot = self
                    .index
                    .page_work
                    .pending
                    .lock()
                    .unwrap()
                    .range(start_slot..ceiling)
                    .next()
                    .map(|(&slot, _)| slot);
                slot.map(|slot| {
                    let more = self
                        .index
                        .with_page_slot(slot, false, |id, rows| inspect_slot(slot, id, rows));
                    (slot, more)
                })
            } else {
                None
            };
            let Some((slot, more)) = scanned else {
                cursor.slot = 0;
                cursor.page = 0;
                cursor.ceiling = None;
                report.completed = true;
                break;
            };
            cursor.slot = slot;
            work += examined.max(1);
            if more != Some(true) {
                cursor.slot += 1;
                cursor.page = 0;
            }
        }
        (out, report)
    }

    pub fn checkpoint_gate(&self, shard: usize) -> Arc<tokio::sync::Mutex<JournalState>> {
        self.checkpoints[shard].clone()
    }

    #[cfg(test)]
    pub fn set_inventory_probe(&self, probe: impl Fn() + Send + Sync + 'static) {
        *self.inventory_probe.lock().unwrap() = Some(Box::new(probe));
    }

    #[cfg(test)]
    fn count_inventory_batch(&self, visits: usize) {
        if let Some(probe) = &*self.inventory_probe.lock().unwrap() {
            probe();
        }
        self.checkpoint_inventory_work[0].fetch_add(visits, Ordering::Relaxed);
        self.checkpoint_inventory_work[1].fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub fn checkpoint_inventory_work(&self) -> (usize, usize) {
        let [visits, locks] = &self.checkpoint_inventory_work;
        (
            visits.load(Ordering::Relaxed),
            locks.load(Ordering::Relaxed),
        )
    }

    pub fn checkpoint_cut(
        &self,
        shard: usize,
        preparation: Preparation,
    ) -> std::io::Result<CheckpointCut> {
        let capture = |ceiling| {
            let mut cut = self.checkpoint_state(shard, preparation)?.cut(ceiling);
            if self.invalidated_journals[shard].load().is_some() {
                cut.snapshot_required = true;
                cut.dirty = true;
            }
            Ok(cut)
        };
        self.index.checkpoint_slot_ceiling(preparation, capture)?
    }

    fn checkpoint_state(
        &self,
        shard: usize,
        preparation: Preparation,
    ) -> std::io::Result<std::sync::MutexGuard<'_, CheckpointShard>> {
        let work = self.index.page_work.shard(shard);
        preparation.lock(|| work.try_lock(), || work.lock())
    }

    #[cfg(test)]
    pub fn with_checkpoint_state_locked(&self, shard: usize, work: impl FnOnce()) {
        let _guard = self.checkpoint_state(shard, Preparation::Wait).unwrap();
        work();
    }

    #[cfg(test)]
    pub fn checkpoint_start(&self, shard: usize) -> (usize, u64, bool) {
        let cut = self.checkpoint_cut(shard, Preparation::Wait).unwrap();
        (cut.ceiling, cut.membership, cut.dirty)
    }

    /// Startup groups compact slab indices once, so restoring many shards does
    /// not rescan the directory 256 times or retain a second set of block keys.
    pub fn recovery_slots(&self) -> [Vec<usize>; SHARDS] {
        let mut shards = std::array::from_fn(|_| Vec::new());
        self.index
            .visit_paged_slots(
                0,
                self.index.policy_scan_ceiling(),
                usize::MAX,
                Preparation::Wait,
                |slot, id| shards[disk_shard_key(id)].push(slot),
            )
            .unwrap();
        shards
    }

    pub fn recovery_address(&self, slot: usize) -> Option<Address> {
        self.index
            .with_page_slot(slot, false, |id, rows| Address::of(rows.disk_id(), id))
    }

    /// Startup is the sole publisher of ages while replay is running.
    pub fn replay_access(
        &self,
        slot: usize,
        change: Change<'_>,
        now: u64,
        replayed: &mut ReplayedAges,
    ) -> u64 {
        let mut future = 0;
        self.index.with_page_slot(slot, true, |_, rows| {
            let get = |page| {
                #[cfg(test)]
                self.replay_row_lookups.fetch_add(1, Ordering::Relaxed);
                rows.get(page)
            };
            let pages = match change {
                Change::Replace(pages) => {
                    // Residency is stable during replay. Only rows populated
                    // by earlier records in this replay can need resetting.
                    for page in std::mem::take(&mut replayed.restored) {
                        get(page).unwrap().restore(None);
                    }
                    replayed.invalid = HashSet::new();
                    pages
                }
                Change::Merge(pages) => pages,
                Change::DeletePage(page) => {
                    if replayed.restored.remove(&page) {
                        get(page).unwrap().restore(None);
                    }
                    replayed.invalid.remove(&page);
                    return;
                }
            };
            for &(page, age) in pages {
                if let Some(row) = get(page) {
                    let valid = age <= now;
                    row.restore(valid.then_some(age));
                    if valid {
                        replayed.restored.insert(page);
                        replayed.invalid.remove(&page);
                    } else {
                        future += 1;
                        replayed.restored.remove(&page);
                        replayed.invalid.insert(page);
                    }
                }
            }
        });
        future
    }

    pub fn recovered_pages(&self, slot: usize, reset: bool) -> (u64, u64) {
        self.index
            .with_page_slot(slot, true, |_, rows| {
                let mut resident = 0;
                let mut missing = 0;
                for (_, row) in rows.iter_from(0) {
                    if reset {
                        row.restore(None);
                    }
                    resident += 1;
                    missing += u64::from(row.age().is_none());
                }
                (resident, missing)
            })
            .unwrap_or_default()
    }

    pub fn recovery_block(&self, slot: usize) -> Option<PagedMutation> {
        self.index
            .with_page_slot(slot, false, |id, _| self.mutation(id.clone()))
    }

    /// Delta checkpoints jump directly between dirty group bits.
    pub fn checkpoint_dirty_slots(
        &self,
        shard: usize,
        cursor: &mut usize,
        ceiling: usize,
        preparation: Preparation,
    ) -> std::io::Result<Vec<usize>> {
        let work = self.checkpoint_state(shard, preparation)?;
        let mut slots = Vec::new();
        while slots.len() < 64 {
            let Some(slot) = work.next_dirty(*cursor, ceiling) else {
                *cursor = ceiling;
                break;
            };
            slots.push(slot);
            *cursor = slot + 1;
        }
        Ok(slots)
    }

    fn checkpoint_pages<T>(
        &self,
        slot: usize,
        preparation: Preparation,
        f: impl FnOnce(&BlockKey, PageSet<'_>) -> std::io::Result<T>,
    ) -> std::io::Result<Option<T>> {
        self.index
            .checkpoint_pages(slot, preparation, f)?
            .transpose()
    }

    pub fn start_checkpoint_sample(
        &self,
        shard: usize,
        slot: usize,
        full: bool,
        membership: u64,
        preparation: Preparation,
        max_pages: usize,
    ) -> std::io::Result<Option<(CheckpointSample, CheckpointBatch)>> {
        self.checkpoint_pages(slot, preparation, |id, rows| {
            if disk_shard_key(id) != shard {
                return Ok(None);
            }
            let address = Address::of(rows.disk_id(), id);
            let work = self.checkpoint_state(shard, preparation)?;
            let version = work.get(slot).map(|group| group.version);
            if !full && version.is_none() {
                return Ok(None);
            }
            let mut sample = CheckpointSample {
                block: id.clone(),
                address,
                slot,
                incarnation: PageIncarnation::of(&rows),
                next_page: Some(0),
                resident: rows.len() != 0,
                version,
            };
            let batch = sample.read(&rows, work, full, membership, max_pages)?;
            Ok(batch.map(|batch| (sample, batch)))
        })
        .map(Option::flatten)
    }

    pub fn checkpoint_tombstones(
        &self,
        shard: usize,
        membership: u64,
        max_groups: usize,
        preparation: Preparation,
    ) -> std::io::Result<Vec<(u64, Removal)>> {
        let work = self.checkpoint_state(shard, preparation)?;
        Ok(work
            .removed
            .range(..=membership)
            .take(max_groups)
            .map(|(&revision, &address)| (revision, address))
            .collect())
    }

    pub fn acknowledge_tombstones(
        &self,
        shard: usize,
        through: u64,
        preparation: Preparation,
    ) -> std::io::Result<()> {
        self.checkpoint_state(shard, preparation)?
            .retire_removals(through);
        Ok(())
    }

    pub fn set_checkpoint_journal(&self, shard: usize, journal: JournalState) {
        *self.checkpoints[shard]
            .try_lock()
            .expect("startup owns access recovery") = journal;
    }

    pub fn invalidate_checkpoint_journal(&self, shard: usize) {
        self.invalidated_journals[shard].store(Some(Arc::new(Instant::now())));
    }

    pub fn begin_checkpoint_snapshot(&self, shard: usize) {
        let mut work = self.checkpoint_state(shard, Preparation::Wait).unwrap();
        let CheckpointShard {
            repair,
            removed,
            membership,
            ..
        } = &mut *work;
        CheckpointShard::require_repair(repair, removed, *membership);
    }

    pub fn prepare_snapshot_replacement(
        &self,
        shard: usize,
        membership: u64,
        preparation: Preparation,
    ) -> std::io::Result<()> {
        let mut work = self.checkpoint_state(shard, preparation)?;
        work.verify_snapshot_cut(membership)?;
        // The generation can change even if sampling cleared no dirty bits.
        let CheckpointShard {
            repair, removed, ..
        } = &mut *work;
        CheckpointShard::require_repair(repair, removed, membership);
        Ok(())
    }

    pub fn finish_checkpoint_snapshot(
        &self,
        shard: usize,
        cut: CheckpointCut,
        preparation: Preparation,
    ) -> std::io::Result<()> {
        let mut work = self.checkpoint_state(shard, preparation)?;
        self.invalidated_journals[shard].store(None);
        if work
            .repair
            .is_some_and(|(revision, _)| revision <= cut.membership)
        {
            work.repair = None;
        }
        work.retire_snapshot_removals(cut.membership);
        // Retire the covered summary in place. A group with a newer mark can
        // conservatively be revisited by the next delta.
        work.dirty.retain(|_, group| group.version > cut.version);
        if work.dirty.is_empty() {
            work.dirty.clear();
        }
        Ok(())
    }

    #[cfg(test)]
    pub fn checkpoint_backlog(&self) -> CheckpointBacklog {
        self.checkpoint_backlog_with(&Flush::Periodic(None))
            .unwrap()
    }

    pub fn checkpoint_backlog_with(&self, flush: &Flush) -> std::io::Result<CheckpointBacklog> {
        let preparation = flush.preparation();
        let mut backlog = CheckpointBacklog::default();
        for (index, shard) in self
            .index
            .page_work
            .shards
            .get()
            .into_iter()
            .flat_map(|shards| shards.iter())
            .enumerate()
        {
            flush.check()?;
            let shard = preparation.lock(|| shard.try_lock(), || shard.lock())?;
            let invalidated = self.invalidated_journals[index].load();
            for dirty in shard.dirty.values() {
                backlog.dirty_blocks += dirty.slots.count_ones() as usize;
                backlog.oldest_dirty = Some(
                    backlog
                        .oldest_dirty
                        .map_or(dirty.oldest, |old| old.min(dirty.oldest)),
                );
            }
            backlog.pending_deletions += shard.removed.len();
            backlog.pending_rebuilds +=
                usize::from(shard.repair.is_some() || invalidated.is_some());
            for since in shard
                .removed
                .first_key_value()
                .map(|(_, removal)| removal.since)
                .into_iter()
                .chain(shard.repair.map(|(_, since)| since))
                .chain(invalidated.as_deref().copied())
            {
                backlog.oldest_structural = Some(
                    backlog
                        .oldest_structural
                        .map_or(since, |old| old.min(since)),
                );
            }
        }
        Ok(backlog)
    }

    #[cfg(test)]
    pub fn dirty_summary(&self) -> (usize, Option<u64>) {
        let backlog = self.checkpoint_backlog();
        (backlog.dirty_blocks, backlog.oldest_dirty)
    }
}

#[derive(Default)]
pub(crate) struct CheckpointBacklog {
    pub dirty_blocks: usize,
    pub oldest_dirty: Option<u64>,
    pub pending_deletions: usize,
    pub pending_rebuilds: usize,
    pub oldest_structural: Option<Instant>,
}

#[derive(Clone, Copy)]
pub(crate) struct CheckpointCut {
    pub ceiling: usize,
    pub membership: u64,
    version: u64,
    pub snapshot_required: bool,
    pub dirty: bool,
}

const CHECKPOINT_BATCH: usize = 64;

/// A round's inventory lets compaction find clean members. It only holds
/// physical slots, which can be reused between inventory and sampling.
pub(crate) struct CheckpointInventory(Box<[Vec<u32>; SHARDS]>);

impl CheckpointInventory {
    #[cfg(test)]
    pub fn gather(life: &PageLifecycle, first_shard: usize, remaining: usize) -> Self {
        Self::gather_interruptible(life, first_shard, remaining, &Flush::Periodic(None)).unwrap()
    }

    pub fn gather_interruptible(
        life: &PageLifecycle,
        first_shard: usize,
        remaining: usize,
        flush: &Flush,
    ) -> std::io::Result<Self> {
        let mut groups = Box::new(std::array::from_fn(|_| Vec::new()));
        let preparation = flush.preparation();
        let ceiling = life
            .index
            .checkpoint_slot_ceiling(preparation, std::convert::identity)?;
        let mut cursor = 0;
        while cursor < ceiling {
            flush.check()?;
            let (next, _visited) = life.index.visit_paged_slots(
                cursor,
                ceiling,
                CHECKPOINT_BATCH,
                preparation,
                |slot, id| {
                    let shard = disk_shard_key(id);
                    if (shard + SHARDS - first_shard) % SHARDS < remaining {
                        groups[shard]
                            .push(u32::try_from(slot).expect("directory slot fits in u32"));
                    }
                },
            )?;
            cursor = next;
            #[cfg(test)]
            life.count_inventory_batch(_visited);
        }
        Ok(Self(groups))
    }

    pub fn take_shard(&mut self, shard: usize) -> Vec<u32> {
        std::mem::take(&mut self.0[shard])
    }
}

pub(crate) struct CheckpointBatch {
    records: [(u32, u64); CHECKPOINT_BATCH],
    len: usize,
    pub replace: bool,
}

impl CheckpointBatch {
    pub fn records(&self) -> &[(u32, u64)] {
        &self.records[..self.len]
    }
}

#[derive(Clone)]
pub(crate) struct CheckpointSample {
    block: BlockKey,
    pub address: Address,
    slot: usize,
    incarnation: PageIncarnation,
    next_page: Option<u32>,
    pub resident: bool,
    version: Option<u64>,
}

impl CheckpointSample {
    pub fn has_more(&self) -> bool {
        self.next_page.is_some()
    }

    fn read(
        &mut self,
        rows: &PageSet<'_>,
        mut work: std::sync::MutexGuard<'_, CheckpointShard>,
        full: bool,
        membership: u64,
        max_pages: usize,
    ) -> std::io::Result<Option<CheckpointBatch>> {
        if full {
            work.verify_snapshot_cut(membership)?;
        } else if work.repair.is_some() {
            return Ok(None);
        }
        #[cfg(test)]
        if full {
            work.snapshot_removal_lookups.0 += 1;
        }
        let work = &mut *work;
        let mut removals = work.removals_by_address.get_mut(&self.address);
        let whole_removed = removals
            .as_ref()
            .is_some_and(|removals| removals.whole.latest > membership);
        if !full && whole_removed {
            return Ok(None);
        }
        let mut batch = CheckpointBatch {
            records: [(0, 0); CHECKPOINT_BATCH],
            len: 0,
            replace: false,
        };
        if full && whole_removed {
            let removals = removals.as_mut().unwrap();
            let whole = &mut removals.whole;
            if removals.deferred_at <= membership && whole.latest > whole.covered_through {
                if whole.covered_through > membership {
                    // A second replacement ends this address with an empty
                    // group. The rest of the shard can still be sealed.
                    removals.deferred_at = whole.latest;
                }
                whole.covered_through = whole.latest;
                batch.replace = true;
                self.next_page = Some(0);
            }
            if removals.deferred_at > membership {
                // A later slot can expose the same persistent address. Keep
                // its refill scheduled without extending the reset's coverage.
                self.next_page = None;
                self.resident = false;
                work.keep_scheduled(self.slot);
                return Ok(Some(batch));
            }
        }
        let mut reschedule = false;
        let mut pages = rows.iter_from(self.next_page.expect("unfinished sample"));
        for (page, row) in pages.by_ref().take(CHECKPOINT_BATCH) {
            #[cfg(test)]
            if full && removals.is_some() {
                work.snapshot_removal_lookups.1 += 1;
            }
            let page_removal = removals
                .as_mut()
                .and_then(|removals| removals.pages.get_mut(&page))
                .filter(|removal| removal.latest > membership);
            let fenced = whole_removed || page_removal.is_some();
            let dirty = row.state.load(Ordering::Relaxed) & DIRTY != 0;
            reschedule |= fenced && dirty;
            if !full && fenced {
                continue;
            }
            if full && dirty && !fenced {
                // From the first clear, only a full retry can recover every
                // sampled age. Keep the cut's revision despite later removals.
                CheckpointShard::require_repair(&mut work.repair, &work.removed, membership);
                row.state.fetch_and(!DIRTY, Ordering::Relaxed);
            }
            if full || dirty {
                if let Some(age) = row.age() {
                    batch.records[batch.len] = (page, age);
                    batch.len += 1;
                    if full {
                        if let Some(removal) = page_removal {
                            removal.covered_through = removal.latest;
                        }
                    }
                    if batch.len == max_pages {
                        break;
                    }
                }
            }
        }
        self.next_page = pages.next().map(|(page, _)| page);
        if reschedule {
            work.keep_scheduled(self.slot);
        }
        Ok(Some(batch))
    }

    pub fn read_next(
        &mut self,
        life: &PageLifecycle,
        full: bool,
        membership: u64,
        preparation: Preparation,
        max_pages: usize,
    ) -> std::io::Result<Option<CheckpointBatch>> {
        life.checkpoint_pages(self.slot, preparation, |id, rows| {
            if id != &self.block {
                return Ok(None);
            }
            if !self.incarnation.matches(&rows) {
                if !full || self.address != Address::of(rows.disk_id(), id) {
                    return Ok(None);
                }
                // The recorded whole removal controls the rewind in read().
                self.incarnation = PageIncarnation::of(&rows);
                self.resident = rows.len() != 0;
            }
            let work = life.checkpoint_state(disk_shard_key(id), preparation)?;
            self.read(&rows, work, full, membership, max_pages)
        })
        .map(Option::flatten)
    }

    pub fn acknowledge(
        &self,
        life: &PageLifecycle,
        membership: u64,
        records: &[(u32, u64)],
        preparation: Preparation,
    ) -> std::io::Result<()> {
        life.checkpoint_pages(self.slot, preparation, |id, rows| {
            if id != &self.block || !self.incarnation.matches(&rows) {
                return Ok(());
            }
            let mut work = life.checkpoint_state(disk_shard_key(id), preparation)?;
            let removals = work.removals_by_address.get(&self.address);
            if work.repair.is_some()
                || removals.is_some_and(|removals| removals.whole.latest > membership)
            {
                return Ok(());
            }
            let mut reschedule = false;
            for &(page, age) in records {
                if let Some(row) = rows.get(page) {
                    let fenced = removals
                        .and_then(|removals| removals.pages.get(&page))
                        .is_some_and(|removal| removal.latest > membership);
                    if !fenced && row.age() == Some(age) {
                        row.state.fetch_and(!DIRTY, Ordering::Relaxed);
                    } else {
                        // A newer touch on an already-dirty page need not
                        // notify the shard. Keep the block scheduled.
                        reschedule = true;
                    }
                }
            }
            if reschedule {
                work.keep_scheduled(self.slot);
            }
            self.clear_summary(&mut work);
            Ok(())
        })?;
        Ok(())
    }

    fn clear_summary(&self, work: &mut CheckpointShard) {
        if !self.has_more()
            && work
                .get(self.slot)
                .is_some_and(|group| Some(group.version) == self.version)
        {
            work.clear(self.slot);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use talon_core::{Backend, ObjectId, Version};

    fn id() -> BlockId {
        BlockId::new(
            ObjectId::new(Backend::S3, "bucket", "key"),
            0,
            131_072,
            Version::new("v1"),
        )
    }

    async fn check_mutation_gate_cleanup_under_registry_contention() {
        let life = PageLifecycle::new();
        let state = life.block(&id());
        let mut hash = DefaultHasher::new();
        state.id.hash(&mut hash);
        let directory = life.directory_gate(hash.finish()).write_owned().await;
        let mut pending = Box::pin(state.lock());
        assert!(futures::poll!(&mut pending).is_pending());
        let registry = life.gates.blocks.lock().await;
        let old = registry[&state.id].clone();
        assert_eq!(old.strong_count(), 1);

        // Schedule replacement ahead of the cleanup of the cancelled waiter.
        let mut replacement = Box::pin(state.lock());
        assert!(futures::poll!(&mut replacement).is_pending());
        drop(pending);
        assert_eq!(old.strong_count(), 0);
        drop(directory);
        drop(registry);
        let replacement = replacement.await;
        while Arc::strong_count(&life.gates) > 2 {
            talon_uring::sleep(std::time::Duration::from_millis(1)).await;
        }

        // Cleanup of the cancelled gate must leave the live replacement in
        // place. Completion of that mutation must also drop without waiting.
        let registry = life.gates.blocks.lock().await;
        assert!(Weak::ptr_eq(
            &registry[&state.id],
            &Arc::downgrade(&replacement._gate),
        ));
        drop(replacement);
        assert_eq!(registry[&state.id].strong_count(), 0);
        drop(registry);
        while !life.gates.blocks.lock().await.is_empty() {
            talon_uring::sleep(std::time::Duration::from_millis(1)).await;
        }
    }

    #[tokio::test]
    async fn mutation_gate_cleanup_under_registry_contention() {
        talon_uring::timeout(
            std::time::Duration::from_secs(2),
            check_mutation_gate_cleanup_under_registry_contention(),
        )
        .await
        .unwrap();
    }

    #[test]
    #[ignore = "requires native io_uring"]
    fn native_mutation_gate_cleanup_under_registry_contention() {
        monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
            .enable_timer()
            .build()
            .unwrap()
            .block_on(async {
                let ring = talon_uring::LocalRing::enter();
                talon_uring::timeout(
                    std::time::Duration::from_secs(2),
                    check_mutation_gate_cleanup_under_registry_contention(),
                )
                .await
                .unwrap();
                ring.drain().await;
            });
    }

    fn sample(
        life: &PageLifecycle,
        id: &BlockId,
        membership: u64,
        full: bool,
    ) -> Vec<(CheckpointSample, CheckpointBatch)> {
        let shard = disk_shard(id);
        let slot = life.recovery_slots()[shard][0];
        let (mut sample, mut batch) = life
            .start_checkpoint_sample(
                shard,
                slot,
                full,
                membership,
                Preparation::Wait,
                CHECKPOINT_BATCH,
            )
            .unwrap()
            .unwrap();
        let mut batches = Vec::new();
        while sample.has_more() {
            batches.push((sample.clone(), batch));
            batch = sample
                .read_next(life, full, membership, Preparation::Wait, CHECKPOINT_BATCH)
                .unwrap()
                .unwrap();
        }
        batches.push((sample, batch));
        batches
    }

    fn acknowledge(
        life: &PageLifecycle,
        membership: u64,
        batches: Vec<(CheckpointSample, CheckpointBatch)>,
    ) -> Vec<(u32, u64)> {
        let mut records = Vec::new();
        for (sample, batch) in batches {
            records.extend_from_slice(batch.records());
            sample
                .acknowledge(life, membership, batch.records(), Preparation::Wait)
                .unwrap();
        }
        records
    }

    fn sample_base(life: &PageLifecycle, id: &BlockId) {
        let shard = disk_shard(id);
        let cut = life.checkpoint_cut(shard, Preparation::Wait).unwrap();
        life.begin_checkpoint_snapshot(shard);
        sample(life, id, cut.membership, true);
        life.finish_checkpoint_snapshot(shard, cut, Preparation::Wait)
            .unwrap();
    }

    #[test]
    fn scan_metrics_accumulate_until_the_round_completes() {
        let mut cursor = ScanCursor::default();
        assert_eq!(cursor.record_batch(1.0, 7, false), None);
        assert_eq!(cursor.record_batch(2.0, 0, true), Some((3.0, 7)));
        assert_eq!(cursor.record_batch(0.5, 0, true), Some((0.5, 0)));
    }

    #[test]
    fn packed_keys_preserve_on_disk_shards() {
        for offset in [0, 1, u64::MAX] {
            let mut id = id();
            id.offset = offset;
            assert_eq!(disk_shard(&id), disk_shard_key(&BlockKey::new(&id)));
        }
    }

    #[test]
    fn read_pin_and_delete_claim_have_one_winner() {
        let life = PageLifecycle::new();
        let id = id();
        let block = life.block(&id);
        for _ in 0..128 {
            block.register_fixture(PageIndex(0), Some(10), 10, true);
            let candidate = block.candidate(PageIndex(0)).unwrap();
            let barrier = Barrier::new(2);
            std::thread::scope(|scope| {
                let read = scope.spawn(|| {
                    barrier.wait();
                    let held = block.acquire(PageIndex(0));
                    barrier.wait();
                    held
                });
                barrier.wait();
                let closed = block.claim(&candidate, 100, Some(10));
                barrier.wait();
                let held = read.join().unwrap();
                assert_ne!(closed, held.is_some());
                drop(held);
                if !closed {
                    assert!(block.claim(&candidate, 100, Some(10)));
                }
                assert!(block.acquire(PageIndex(0)).is_none());
                assert!(life.index.clear_page(&id, PageIndex(0)));
                assert!(block.acquire(PageIndex(0)).is_none());
            });
        }
    }

    #[test]
    fn sparse_pin_survives_row_moves_and_does_not_touch_reused_slots() {
        let life = PageLifecycle::new();
        let id = id();
        let block = life.block(&id);
        let page = PageIndex(100_000);
        block.register_fixture(page, Some(10), 10, false);
        let stale = block.candidate(page).unwrap();
        let old_read = block.acquire(page).unwrap();
        for index in 0..700 {
            block.register_fixture(PageIndex(index), Some(10), 10, false);
        }
        assert!(!block.claim(&stale, 100, None));
        for index in 0..700 {
            assert!(life.index.clear_page(&id, PageIndex(index)));
        }
        assert!(!block.claim(&stale, 100, None));
        assert!(life.index.clear_page(&id, page));
        block.register_fixture(page, Some(20), 20, false);
        let reincarnated = block.acquire(page).unwrap();
        old_read.record_access_and_release(Some(99));
        assert_eq!(block.last_access(page.0), Some(20));
        assert!(block.claim_all_pages().is_none());
        life.index.remove(&id);
        block.register_fixture(page, Some(30), 30, false);
        reincarnated.record_access_and_release(Some(98));
        assert_eq!(block.last_access(page.0), Some(30));
        let fresh = block.candidate(page).unwrap();
        assert!(!block.claim(&stale, 100, None));
        assert!(block.claim(&fresh, 100, None));
    }

    #[test]
    fn same_millisecond_success_invalidates_a_candidate_without_dirtying_ages() {
        let life = PageLifecycle::new();
        let id = id();
        let block = life.block(&id);
        let page = PageIndex(0);
        block.register_fixture(page, Some(10), 10, true);
        sample_base(&life, &id);
        let stale = block.candidate(page).unwrap();
        block
            .acquire(page)
            .unwrap()
            .record_access_and_release(Some(10));
        assert!(!block.claim(&stale, 100, None));
        assert_eq!(life.dirty_summary(), (0, None));
        let current = block.candidate(page).unwrap();
        assert!(!block.claim(&stale, 100, None));
        drop(block.acquire(page).unwrap());
        assert!(block.claim(&current, 100, None));
    }

    #[test]
    fn checkpoint_recovers_access_completed_after_slot_selection() {
        for full in [true, false] {
            let life = PageLifecycle::new();
            let id = id();
            let block = life.block(&id);
            let shard = disk_shard(&id);
            let page = PageIndex(0);
            block.register_fixture(page, Some(10), 10, true);
            sample_base(&life, &id);
            block
                .acquire(page)
                .unwrap()
                .record_access_and_release(Some(100));
            let cut = life.checkpoint_cut(shard, Preparation::Wait).unwrap();
            let slot = if full {
                CheckpointInventory::gather(&life, shard, 1).take_shard(shard)[0] as usize
            } else {
                life.checkpoint_dirty_slots(shard, &mut 0, cut.ceiling, Preparation::Wait)
                    .unwrap()[0]
            };
            block
                .acquire(page)
                .unwrap()
                .record_access_and_release(Some(101));
            let (sample, batch) = life
                .start_checkpoint_sample(
                    shard,
                    slot,
                    full,
                    cut.membership,
                    Preparation::Wait,
                    CHECKPOINT_BATCH,
                )
                .unwrap()
                .unwrap();
            assert_eq!(batch.records(), &[(0, 101)]);
            if full {
                assert_eq!(life.dirty_summary(), (1, Some(100)));
                life.finish_checkpoint_snapshot(shard, cut, Preparation::Wait)
                    .unwrap();
            } else {
                sample
                    .acknowledge(&life, cut.membership, batch.records(), Preparation::Wait)
                    .unwrap();
            }
            assert_eq!(life.dirty_summary(), (0, None));
        }
    }

    #[test]
    fn full_checkpoint_round_visits_the_directory_once() {
        const SLOT_COUNT: usize = 16_384;
        let life = PageLifecycle::new();
        for offset in 0..SLOT_COUNT {
            let id = BlockId {
                offset: offset as u64,
                block_size: 1,
                ..id()
            };
            life.block(&id)
                .register_fixture(PageIndex(0), Some(10), 10, true);
        }
        assert_eq!(life.checkpoint_inventory_work(), (0, 0));
        let mut inventory = CheckpointInventory::gather(&life, 0, SHARDS);
        let mut slots = BTreeSet::new();
        for shard in 0..SHARDS {
            for slot in inventory.take_shard(shard) {
                let block = life.recovery_block(slot as usize).unwrap();
                assert_eq!(disk_shard_key(&block.id), shard);
                assert!(slots.insert(slot));
            }
        }
        assert_eq!(slots.len(), SLOT_COUNT);
        let (visits, locks) = life.checkpoint_inventory_work();
        assert_eq!(locks, SLOT_COUNT / CHECKPOINT_BATCH);
        assert_eq!(visits, SLOT_COUNT);
        eprintln!(
            "full-round directory visits: old={}, current={visits}",
            SLOT_COUNT * SHARDS
        );
    }

    #[test]
    fn catalog_delta_sampling_allows_independent_reads_between_batches() {
        use crate::catalog::{Operation, StoreKind};

        const PAGES: u32 = 65_536;
        const PAGE_SIZE: u32 = 16;
        let mut id = id();
        id.block_size = PAGES * PAGE_SIZE;
        let neighbor = BlockId {
            offset: 1,
            ..id.clone()
        };
        let directory = Arc::new(RwLock::new(crate::index::Directory::default()));
        directory.write().unwrap().attach(PAGE_SIZE);
        let life = PageLifecycle::with_index(
            Arc::new(crate::BlockIndex::from_catalog(directory.clone())),
            true,
        );
        let block = life.block(&id);
        let cold = life.block(&neighbor);
        let shard = disk_shard(&id);
        {
            let mut directory = directory.write().unwrap();
            for (id, count) in [(&id, PAGES), (&neighbor, 1)] {
                let len = u64::from(id.block_size);
                for page in 0..count {
                    directory.apply(
                        id,
                        StoreKind::Paged,
                        &Operation::Put { page, len },
                        None,
                        Some(512),
                    );
                }
            }
        }
        block
            .acquire(PageIndex(0))
            .unwrap()
            .record_access_and_release(Some(10));
        let (ceiling, membership, _) = life.checkpoint_start(shard);
        let slot = life
            .checkpoint_dirty_slots(shard, &mut 0, ceiling, Preparation::Wait)
            .unwrap()[0];
        let (mut cursor, first) = life
            .start_checkpoint_sample(
                shard,
                slot,
                false,
                membership,
                Preparation::Wait,
                CHECKPOINT_BATCH,
            )
            .unwrap()
            .unwrap();
        assert_eq!(first.records(), &[(0, 10)]);
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    cold.acquire(PageIndex(0))
                        .unwrap()
                        .record_access_and_release(Some(11));
                    block
                        .acquire(PageIndex(PAGES - 1))
                        .unwrap()
                        .record_access_and_release(Some(12));
                    block
                        .acquire(PageIndex(0))
                        .unwrap()
                        .record_access_and_release(Some(13));
                })
                .join()
                .unwrap();
        });
        cursor
            .acknowledge(&life, membership, first.records(), Preparation::Wait)
            .unwrap();
        let mut records = Vec::new();
        let mut boundaries = 0;
        while cursor.has_more() {
            let batch = cursor
                .read_next(
                    &life,
                    false,
                    membership,
                    Preparation::Wait,
                    CHECKPOINT_BATCH,
                )
                .unwrap()
                .unwrap();
            cursor
                .acknowledge(&life, membership, batch.records(), Preparation::Wait)
                .unwrap();
            records.extend_from_slice(batch.records());
            boundaries += 1;
        }
        assert_eq!(boundaries, PAGES as usize / CHECKPOINT_BATCH - 1);
        assert_eq!(records, vec![(PAGES - 1, 12)]);
        let next = sample(&life, &id, membership, false);
        assert_eq!(acknowledge(&life, membership, next), vec![(0, 13)]);
    }

    #[test]
    fn checkpoint_never_combines_pages_from_reused_slot_incarnations() {
        let life = PageLifecycle::new();
        let id = id();
        let block = life.block(&id);
        let shard = disk_shard(&id);
        let last = PageIndex(CHECKPOINT_BATCH as u32);
        for page in 0..=last.0 {
            block.register_fixture(PageIndex(page), Some(10), 10, true);
        }
        let (ceiling, membership, _) = life.checkpoint_start(shard);
        let slot = life
            .checkpoint_dirty_slots(shard, &mut 0, ceiling, Preparation::Wait)
            .unwrap()[0];
        let (mut cursor, first) = life
            .start_checkpoint_sample(
                shard,
                slot,
                false,
                membership,
                Preparation::Wait,
                CHECKPOINT_BATCH,
            )
            .unwrap()
            .unwrap();
        life.index.remove(&id).unwrap();
        block.register_fixture(last, Some(30), 30, true);
        assert!(cursor
            .read_next(
                &life,
                false,
                membership,
                Preparation::Wait,
                CHECKPOINT_BATCH
            )
            .unwrap()
            .is_none());
        cursor
            .acknowledge(&life, membership, first.records(), Preparation::Wait)
            .unwrap();

        // The reincarnated address cannot be sampled through the old cut.
        assert!(life
            .start_checkpoint_sample(shard, slot, false, membership, Preparation::Wait, 1)
            .unwrap()
            .is_none());
        let (_, next, dirty) = life.checkpoint_start(shard);
        assert!(dirty);
        let removed = life
            .checkpoint_tombstones(shard, next, 1, Preparation::Wait)
            .unwrap();
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0].0, next);
        assert_eq!(
            removed[0].1.address,
            crate::page_access_shard::standalone(&id)
        );
        assert_eq!(removed[0].1.page, None);
        life.acknowledge_tombstones(shard, next, Preparation::Wait)
            .unwrap();
        let replacement = sample(&life, &id, next, false);
        assert_eq!(acknowledge(&life, next, replacement), vec![(last.0, 30)]);
        assert!(!life.checkpoint_start(shard).2);
    }

    #[test]
    fn full_checkpoint_removal_lookups_scale_with_sampled_pages() {
        for (page_count, removals) in [(128, 32), (128, 4096), (1024, 4096)] {
            let life = PageLifecycle::new();
            let id = id();
            let block = life.block(&id);
            let shard = disk_shard(&id);
            for page in 0..page_count {
                block.register_fixture(PageIndex(page), Some(10), 10, true);
            }
            let cut = life.checkpoint_cut(shard, Preparation::Wait).unwrap();
            for i in 0..removals {
                let page = PageIndex(i % (page_count / 2));
                assert!(life.index.clear_page(&id, page));
                block.register_fixture(page, Some(20), 20, true);
            }
            let batches = sample(&life, &id, cut.membership, true);
            assert_eq!(batches.len(), page_count as usize / CHECKPOINT_BATCH);
            assert!(batches.iter().all(|(_, batch)| !batch.replace));
            let actual: Vec<_> = batches
                .iter()
                .flat_map(|(_, batch)| batch.records().iter().copied())
                .collect();
            let expected: Vec<_> = (0..page_count)
                .map(|page| {
                    (
                        page,
                        if page < removals.min(page_count / 2) {
                            20
                        } else {
                            10
                        },
                    )
                })
                .collect();
            assert_eq!(actual, expected);
            let work = life.checkpoint_state(shard, Preparation::Wait).unwrap();
            assert_eq!(work.removed.len(), removals as usize);
            assert_eq!(
                work.snapshot_removal_lookups,
                (batches.len(), page_count as usize)
            );
            drop(work);
            life.finish_checkpoint_snapshot(shard, cut, Preparation::Wait)
                .unwrap();
            assert_eq!(life.checkpoint_backlog().pending_deletions, 0);
        }
    }

    #[test]
    fn checkpoint_racing_read_and_fill_keeps_the_newest_ages() {
        for _ in 0..64 {
            let life = PageLifecycle::new();
            let id = id();
            let block = life.block(&id);
            let first = PageIndex(0);
            let second = PageIndex(100_000);
            let shard = disk_shard(&id);
            block.register_fixture(first, Some(10), 10, true);
            sample_base(&life, &id);
            let (_, generation, _) = life.checkpoint_start(shard);
            block
                .acquire(first)
                .unwrap()
                .record_access_and_release(Some(20));
            let reader = block.acquire(first).unwrap();
            let barrier = Barrier::new(2);
            std::thread::scope(|scope| {
                let update = scope.spawn(|| {
                    barrier.wait();
                    block.register_fixture(second, Some(40), 40, true);
                    reader.record_access_and_release(Some(30));
                });
                barrier.wait();
                let snapshot = sample(&life, &id, generation, false);
                let records = acknowledge(&life, generation, snapshot);
                update.join().unwrap();
                let mut persisted: BTreeMap<_, _> = records.into_iter().collect();
                if life.checkpoint_start(shard).2 {
                    let retry = sample(&life, &id, generation, false);
                    persisted.extend(acknowledge(&life, generation, retry));
                }
                assert_eq!(persisted.get(&first.0), Some(&30));
                assert_eq!(persisted.get(&second.0), Some(&40));
            });
        }
    }

    #[test]
    fn discarded_frame_keeps_dirty_ages_and_success_clears_only_the_sampled_version() {
        let life = PageLifecycle::new();
        let id = id();
        let block = life.block(&id);
        let shard = disk_shard(&id);
        let page = PageIndex(0);
        block.register_fixture(page, Some(10), 10, true);
        let (_, membership, _) = life.checkpoint_start(shard);
        let failed = sample(&life, &id, membership, false);
        assert_eq!(failed[0].1.records(), &[(0, 10)]);
        drop(failed);
        assert_eq!(life.dirty_summary(), (1, Some(10)));

        let synced = sample(&life, &id, membership, false);
        block
            .acquire(page)
            .unwrap()
            .record_access_and_release(Some(20));
        assert_eq!(acknowledge(&life, membership, synced), vec![(0, 10)]);
        assert_eq!(life.dirty_summary(), (1, Some(10)));
        let retry = sample(&life, &id, membership, false);
        assert_eq!(acknowledge(&life, membership, retry), vec![(0, 20)]);
        assert_eq!(life.dirty_summary(), (0, None));
    }

    #[test]
    fn snapshot_retry_survives_retired_dirty_bits_and_later_membership() {
        let life = PageLifecycle::new();
        let id = id();
        let shard = disk_shard(&id);
        let block = life.block(&id);
        let page = PageIndex(0);
        block.register_fixture(page, Some(10), 10, true);
        let old = life.checkpoint_cut(shard, Preparation::Wait).unwrap();
        sample(&life, &id, old.membership, true);
        assert_eq!(life.dirty_summary(), (1, Some(10)));
        assert_eq!(
            block
                .hold_rows()
                .read()
                .unwrap()
                .get(&0)
                .unwrap()
                .state
                .load(Ordering::Relaxed)
                & DIRTY,
            0
        );
        assert!(
            life.checkpoint_cut(shard, Preparation::Wait)
                .unwrap()
                .snapshot_required
        );

        life.index.remove(&id);
        block.register_fixture(page, Some(30), 30, true);
        assert!(life
            .checkpoint_state(shard, Preparation::Wait)
            .unwrap()
            .verify_snapshot_cut(old.membership)
            .is_ok());
        // A detach after the cut survives publication as a scoped record.
        life.finish_checkpoint_snapshot(shard, old, Preparation::Wait)
            .unwrap();
        let current = life.checkpoint_cut(shard, Preparation::Wait).unwrap();
        assert!(!current.snapshot_required);
        assert_eq!(life.checkpoint_backlog().pending_deletions, 1);
        assert!(life
            .start_checkpoint_sample(shard, 0, false, old.membership, Preparation::Wait, 1)
            .unwrap()
            .is_none());
        let retry = sample(&life, &id, current.membership, true);
        assert_eq!(retry[0].1.records(), &[(0, 30)]);
        life.finish_checkpoint_snapshot(shard, current, Preparation::Wait)
            .unwrap();
        assert!(!life.checkpoint_start(shard).2);
    }

    #[test]
    fn snapshot_retry_leaves_later_unseen_removal_of_a_previously_covered_page() {
        let life = PageLifecycle::new();
        let id = id();
        let shard = disk_shard(&id);
        let block = life.block(&id);
        block.register_fixture(PageIndex(0), Some(10), 10, true);
        let page = PageIndex(1);
        block.register_fixture(page, Some(10), 10, true);
        let abandoned = life.checkpoint_cut(shard, Preparation::Wait).unwrap();
        assert!(life.index.clear_page(&id, page));
        block.register_fixture(page, Some(20), 20, true);
        assert_eq!(
            sample(&life, &id, abandoned.membership, true)[0]
                .1
                .records(),
            &[(0, 10), (1, 20)]
        );
        let address = crate::page_access_shard::standalone(&id);
        let coverage = life
            .checkpoint_state(shard, Preparation::Wait)
            .unwrap()
            .removals_by_address[&address]
            .pages[&page.0]
            .covered_through;
        assert_eq!(coverage, abandoned.membership + 1);

        let retry = life.checkpoint_cut(shard, Preparation::Wait).unwrap();
        sample(&life, &id, retry.membership, true);
        assert!(life.index.clear_page(&id, page));
        block.register_fixture(page, Some(30), 30, true);
        life.finish_checkpoint_snapshot(shard, retry, Preparation::Wait)
            .unwrap();
        let current = life.checkpoint_cut(shard, Preparation::Wait).unwrap();
        let remaining = life
            .checkpoint_tombstones(shard, current.membership, 2, Preparation::Wait)
            .unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].0, current.membership);
        assert!(remaining[0].0 > retry.membership);
        assert_eq!(remaining[0].1.page, Some(page.0));
    }

    #[test]
    fn snapshot_stops_sampling_when_tombstones_overflow_its_cut() {
        let life = PageLifecycle::new();
        let id = id();
        let shard = disk_shard(&id);
        let block = life.block(&id);
        for page in 0..2 {
            block.register_fixture(PageIndex(page), Some(10), 10, true);
        }
        let cut = life.checkpoint_cut(shard, Preparation::Wait).unwrap();
        let slot = life.recovery_slots()[shard][0];
        let (mut active, _) = life
            .start_checkpoint_sample(shard, slot, true, cut.membership, Preparation::Wait, 1)
            .unwrap()
            .unwrap();
        assert!(active.has_more());
        for _ in 0..=MAX_TOMBSTONES {
            assert!(life.index.clear_page(&id, PageIndex(0)));
            block.register_fixture(PageIndex(0), Some(20), 20, true);
        }
        let err = active
            .read_next(&life, true, cut.membership, Preparation::Wait, 1)
            .err()
            .expect("overflow invalidates the active cut");
        assert_eq!(err.kind(), std::io::ErrorKind::Interrupted);
        let repair = life
            .checkpoint_state(shard, Preparation::Wait)
            .unwrap()
            .repair;
        assert!(repair.unwrap().0 > cut.membership);
        let err = life
            .prepare_snapshot_replacement(shard, cut.membership, Preparation::Wait)
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::Interrupted);
        assert_eq!(
            life.checkpoint_state(shard, Preparation::Wait)
                .unwrap()
                .repair,
            repair
        );
        assert!(
            life.checkpoint_cut(shard, Preparation::Wait)
                .unwrap()
                .snapshot_required
        );
    }

    #[test]
    fn bounded_tombstones_preserve_later_changes() {
        let life = PageLifecycle::new();
        let id = id();
        let shard = disk_shard(&id);
        let block = life.block(&id);
        let page = PageIndex(0);
        for _ in 0..9000 {
            block.register_fixture(page, None, 1, false);
            life.index.remove(&id);
        }
        let cut = life.checkpoint_cut(shard, Preparation::Wait).unwrap();
        assert!(cut.snapshot_required);
        let removed = life
            .checkpoint_tombstones(shard, cut.membership, usize::MAX, Preparation::Wait)
            .unwrap();
        assert_eq!(removed.len(), 9000 - MAX_TOMBSTONES - 1);
        life.finish_checkpoint_snapshot(shard, cut, Preparation::Wait)
            .unwrap();

        block.register_fixture(page, None, 1, false);
        life.index.remove(&id);
        let latest = life.checkpoint_cut(shard, Preparation::Wait).unwrap();
        assert!(latest.dirty);
        assert!(!latest.snapshot_required);
        let removed = life
            .checkpoint_tombstones(shard, latest.membership, 1, Preparation::Wait)
            .unwrap();
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0].0, latest.membership);
        assert_eq!(
            removed[0].1.address,
            crate::page_access_shard::standalone(&id)
        );
        assert_eq!(removed[0].1.page, None);
    }

    #[test]
    fn untracked_pages_scan_only_retries_and_pending_cleanup() {
        let life = PageLifecycle::with_index(Arc::new(crate::BlockIndex::new()), false);
        let id = id();
        let block = life.block(&id);
        for page in (0..10_000).map(PageIndex) {
            block.register_fixture(page, Some(10), 10, false);
        }
        assert!(block.hold_rows().read().unwrap().ages.is_empty());
        let (_, clean) = life.scan(&mut ScanCursor::default(), 10, 100, None, 10);
        assert!(clean.completed);
        assert_eq!(clean.checked, 0);
        let page = PageIndex(9000);
        let candidate = block.candidate(page).unwrap();
        assert!(block.claim(&candidate, 100, None));
        block.abort(&candidate, 1);
        let (batch, report) = life.scan(&mut ScanCursor::default(), 10, 100, None, 10);
        assert_eq!(report.checked, 1);
        assert_eq!(batch[0].reason, 1);
        block
            .acquire(page)
            .unwrap()
            .record_access_and_release(Some(30));
        let (batch, clean) = life.scan(&mut ScanCursor::default(), 10, 100, None, 10);
        assert!(batch.is_empty());
        assert_eq!(clean.checked, 0);
        for page in (0..10_000).map(PageIndex) {
            assert!(life.index.clear_page(&id, page));
        }
        let (_, cleanup) = life.scan(&mut ScanCursor::default(), 10, 100, None, 10);
        assert_eq!(cleanup.empty.len(), 1);
        life.index.remove(&id);
        let (_, clean) = life.scan(&mut ScanCursor::default(), 10, 100, None, 10);
        assert!(clean.empty.is_empty());
        assert_eq!(life.dirty_summary(), (0, None));
    }

    #[test]
    fn saturated_reader_count_never_produces_an_uncounted_guard() {
        let life = PageLifecycle::new();
        let block = life.block(&id());
        let page = PageIndex(0);
        block.register_fixture(page, None, 0, false);
        let mut readers: Vec<_> = (0..u16::MAX)
            .map(|_| block.acquire(page).unwrap())
            .collect();
        assert!(block.acquire(page).is_none());
        assert!(block.candidate(page).is_none());
        drop(readers.pop());
        readers.push(block.acquire(page).unwrap());
        drop(readers);
        assert!(block.candidate(page).is_some());
    }

    #[test]
    fn retry_scan_continues_past_a_full_batch_of_pinned_pages() {
        let life = PageLifecycle::with_index(Arc::new(crate::BlockIndex::new()), false);
        let block = life.block(&id());
        for page in (0..65).map(PageIndex) {
            block.register_fixture(page, None, 0, false);
            let candidate = block.candidate(page).unwrap();
            assert!(block.claim(&candidate, 0, None));
            block.abort(&candidate, 1);
        }
        let _readers: Vec<_> = (0..64)
            .map(|page| block.acquire(PageIndex(page)).unwrap())
            .collect();
        let mut cursor = ScanCursor::default();
        let (first, report) = life.scan(&mut cursor, 64, 0, None, 64);
        assert!(first.is_empty());
        assert_eq!(report.checked, 64);
        let (second, report) = life.scan(&mut cursor, 64, 0, None, 64);
        assert_eq!(report.checked, 1);
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].page, PageIndex(64));
        assert!(report.completed);
    }
}
