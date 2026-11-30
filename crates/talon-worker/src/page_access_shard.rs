//! Advisory ages, addressed by the catalog's durable block incarnation.
mod legacy;

use crate::background::BackgroundBudget;
use crate::block_key::BlockKey;
use crate::catalog::DiskId;
use std::{
    fs::File,
    future::Future,
    hash::{DefaultHasher, Hash, Hasher},
    io::{self, BufRead, BufReader, Read},
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, LockResult, Mutex, TryLockResult,
    },
};
use tokio::{
    io::{AsyncSeekExt, AsyncWriteExt},
    sync::{watch, OwnedSemaphorePermit, Semaphore},
    time::Instant,
};
use xxhash_rust::xxh3::xxh3_64;

const SNAPSHOT_MAGIC: &[u8; 8] = b"TLNSHR03";
const LOG_MAGIC: &[u8; 8] = b"TLNPAL02";
pub(crate) const LOG_NAME: &str = "access.log";
pub(crate) const FILE_NAME: &str = "access.shard";
pub(crate) const TEMP_PREFIX: &str = "access.shard.tmp.";
const HEADER: usize = 20;
const FRAME_HEADER: usize = 12;
pub(crate) const GROUP_HEADER: usize = 11;
pub(crate) const PAGE_BYTES: usize = 12;
pub(crate) const FRAME_BYTES: usize = 64 << 10;
pub(crate) const MAX_REMOVAL_BYTES: usize = GROUP_HEADER + 4;
const MAX_BODY: usize = FRAME_BYTES - FRAME_HEADER;
const COMPACT_BYTES: u64 = 1 << 20;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum Address {
    Catalog(DiskId),
    Standalone(u64),
}

impl Address {
    pub(crate) fn of(disk: Option<DiskId>, key: &BlockKey) -> Self {
        disk.map_or_else(
            || {
                // Match PagedBlockStore's standalone disk directory.
                let mut hasher = DefaultHasher::new();
                key.hash(&mut hasher);
                Self::Standalone(hasher.finish())
            },
            Self::Catalog,
        )
    }
}

#[derive(Clone, Copy)]
pub(crate) struct JournalState {
    pub generation: u64,
    pub snapshot_bytes: u64,
    pub log_bytes: u64,
    pub full: bool,
    recovered_log_needs_sync: bool,
}

impl Default for JournalState {
    fn default() -> Self {
        Self {
            generation: 0,
            snapshot_bytes: 0,
            log_bytes: 0,
            full: true,
            recovered_log_needs_sync: false,
        }
    }
}

impl JournalState {
    pub fn compact(self) -> bool {
        self.full || self.log_bytes >= COMPACT_BYTES.max(self.snapshot_bytes.div_ceil(2))
    }
}

#[derive(Clone)]
pub(crate) enum Flush {
    Periodic(Option<watch::Receiver<bool>>),
    Shutdown {
        deadline: Instant,
        remaining: Arc<AtomicUsize>,
    },
}

#[derive(Clone, Copy)]
pub(crate) enum Preparation<'a> {
    Wait,
    UntilStop(&'a watch::Receiver<bool>),
    Try,
}

impl Preparation<'_> {
    pub fn lock<T>(
        self,
        try_lock: impl Fn() -> TryLockResult<T>,
        lock: impl FnOnce() -> LockResult<T>,
    ) -> io::Result<T> {
        match self {
            Self::Wait => Ok(lock().unwrap()),
            Self::Try => crate::runtime::uncontended(try_lock())
                .ok_or_else(|| io::ErrorKind::Interrupted.into()),
            Self::UntilStop(stop) => loop {
                if stopped(stop) {
                    return Err(io::ErrorKind::Interrupted.into());
                }
                if let Some(guard) = crate::runtime::uncontended(try_lock()) {
                    return Ok(guard);
                }
                // std locks have no timed acquisition. Only the blocking
                // worker waits here, so stop can drain a started preparation.
                std::thread::sleep(std::time::Duration::from_millis(2));
            },
        }
    }
}

fn stopped(stop: &watch::Receiver<bool>) -> bool {
    *stop.borrow() || stop.has_changed().is_err()
}

impl Flush {
    pub fn shutdown(deadline: Instant, bytes: usize) -> Self {
        Self::Shutdown {
            deadline,
            remaining: Arc::new(AtomicUsize::new(bytes)),
        }
    }

    pub fn check(&self) -> io::Result<()> {
        let stopped = match self {
            Self::Periodic(stop) => stop.as_ref().is_some_and(stopped),
            Self::Shutdown { deadline, .. } => Instant::now() >= *deadline,
        };
        if stopped {
            return Err(io::ErrorKind::Interrupted.into());
        }
        Ok(())
    }

    pub fn byte_limit(&self) -> usize {
        match self {
            Self::Periodic(_) => usize::MAX,
            Self::Shutdown { remaining, .. } => remaining.load(Ordering::Relaxed),
        }
    }

    pub fn preparation(&self) -> Preparation<'_> {
        match self {
            Self::Periodic(None) => Preparation::Wait,
            Self::Periodic(Some(stop)) => Preparation::UntilStop(stop),
            Self::Shutdown { .. } => Preparation::Try,
        }
    }

    pub fn is_shutdown(&self) -> bool {
        matches!(self, Self::Shutdown { .. })
    }

    pub async fn wait<T>(&self, work: impl Future<Output = T>) -> io::Result<T> {
        self.check()?;
        match self {
            Self::Periodic(Some(stop)) => {
                let mut stop = stop.clone();
                tokio::select! {
                    biased;
                    _ = stop.wait_for(|stopped| *stopped) => Err(io::ErrorKind::Interrupted.into()),
                    result = work => Ok(result),
                }
            }
            Self::Periodic(None) => Ok(work.await),
            Self::Shutdown { deadline, .. } => tokio::time::timeout_at(*deadline, work)
                .await
                .map_err(|_| io::ErrorKind::Interrupted.into()),
        }
    }

    // A caller can discard queued work on stop. Once a mutable closure
    // claims the work, its owner waits for it to finish.
    pub async fn blocking<T: Send + 'static>(
        &self,
        mutable: bool,
        work: impl FnOnce(&Flush) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        self.check()?;
        let pending = Arc::new(Mutex::new(Some(work)));
        let start = pending.clone();
        let flush = self.clone();
        let mut task = tokio::task::spawn_blocking(move || {
            let work = start
                .lock()
                .unwrap()
                .take()
                .ok_or(io::ErrorKind::Interrupted)?;
            flush.check()?;
            work(&flush)
        });
        match self.wait(&mut task).await {
            Ok(result) => result?,
            Err(error) => {
                // Drop queued captures now, even if the pool has no free
                // thread to observe the abort and reclaim the task.
                let queued = pending.lock().unwrap().take();
                if mutable && queued.is_none() {
                    task.await?
                } else {
                    task.abort();
                    Err(error)
                }
            }
        }
    }

    fn admit_write(&self, bytes: usize) -> io::Result<()> {
        self.check()?;
        if let Self::Shutdown { remaining, .. } = self {
            remaining
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                    left.checked_sub(bytes)
                })
                .map_err(|_| io::ErrorKind::Interrupted)?;
        }
        Ok(())
    }

    async fn grant(
        &self,
        budget: Option<&BackgroundBudget>,
        slots: &Arc<Semaphore>,
        bytes: usize,
    ) -> io::Result<OwnedSemaphorePermit> {
        let permit = self
            .wait(async {
                if let Some(budget) = budget.filter(|_| bytes != 0) {
                    budget.bytes(bytes).await;
                }
                slots
                    .clone()
                    .acquire_owned()
                    .await
                    .expect("background I/O slots remain open")
            })
            .await?;
        self.check()?;
        Ok(permit)
    }
}

fn header(magic: &[u8; 8], page_size: u32, generation: u64) -> [u8; HEADER] {
    let mut bytes = [0; HEADER];
    bytes[..8].copy_from_slice(magic);
    bytes[8..16].copy_from_slice(&generation.to_le_bytes());
    bytes[16..].copy_from_slice(&page_size.to_le_bytes());
    bytes
}

fn open_access(path: &Path) -> io::Result<Option<BufReader<File>>> {
    match File::open(path) {
        Ok(file) => Ok(Some(BufReader::with_capacity(FRAME_BYTES, file))),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn read_header(reader: &mut impl Read, magic: &[u8; 8]) -> io::Result<Option<(u64, u32)>> {
    let mut bytes = [0; HEADER];
    if !read_complete(reader, &mut bytes)? || &bytes[..8] != magic {
        return Ok(None);
    }
    let generation = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
    let page_size = u32::from_le_bytes(bytes[16..].try_into().unwrap());
    Ok((generation != 0).then_some((generation, page_size)))
}

fn read_complete(reader: &mut impl Read, bytes: &mut [u8]) -> io::Result<bool> {
    match reader.read_exact(bytes) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(false),
        Err(error) => Err(error),
    }
}

fn log_generation(reader: &mut BufReader<File>) -> io::Result<u64> {
    let mut prefix = [0; 16];
    if read_complete(reader, &mut prefix)?
        && (&prefix[..8] == LOG_MAGIC || &prefix[..8] == legacy::LOG)
    {
        return Ok(u64::from_le_bytes(prefix[8..].try_into().unwrap()));
    }
    Ok(0)
}

fn next_generation(log: &Path, base: u64) -> io::Result<u64> {
    // The old log can survive a crash after the snapshot rename.
    let log_generation = match open_access(log)? {
        Some(mut reader) => log_generation(&mut reader)?,
        None => 0,
    };
    let previous = if base == 0 { log_generation } else { base };
    let next = previous.checked_add(1).unwrap_or(1);
    Ok(if next == log_generation {
        next.checked_add(1).unwrap_or(1)
    } else {
        next
    })
}

pub(crate) struct Recovery {
    pub journal: JournalState,
    pub corrupt: bool,
    pub legacy: Option<
        std::collections::HashMap<talon_core::BlockId, crate::page_access_store::AccessRecovery>,
    >,
}

impl Recovery {
    fn corrupt() -> Self {
        Self {
            journal: JournalState::default(),
            corrupt: true,
            legacy: None,
        }
    }
}

/// Apply frames to the already recovered residency index. A corrupt base is
/// rejected by the caller. A damaged log keeps its verified prefix and requires
/// a new cut. OS read errors propagate separately from format errors.
pub(crate) enum Change<'a> {
    Merge(&'a [(u32, u64)]),
    Replace(&'a [(u32, u64)]),
    DeletePage(u32),
}

pub(crate) fn recover(
    dir: &Path,
    shard: usize,
    page_size: u32,
    now: u64,
    mut apply: impl FnMut(Address, Change<'_>),
) -> io::Result<Option<Recovery>> {
    let Some(mut snapshot) = open_access(&dir.join(FILE_NAME))? else {
        return Ok(None);
    };
    if legacy::is_snapshot(snapshot.fill_buf()?) {
        let recovery = legacy::load(dir, snapshot, shard, page_size, now)?.map_or_else(
            Recovery::corrupt,
            |old| Recovery {
                journal: JournalState {
                    generation: old.generation,
                    ..JournalState::default()
                },
                corrupt: false,
                legacy: Some(old.records),
            },
        );
        return Ok(Some(recovery));
    }
    let Some((generation, size)) = read_header(&mut snapshot, SNAPSHOT_MAGIC)? else {
        return Ok(Some(Recovery::corrupt()));
    };
    if size != page_size {
        return Ok(Some(Recovery::corrupt()));
    }
    let snapshot_end = replay(&mut snapshot, shard, true, &mut apply)?;
    let Some(snapshot_bytes) = snapshot_end else {
        return Ok(Some(Recovery::corrupt()));
    };
    let mut state = JournalState {
        generation,
        snapshot_bytes,
        log_bytes: 0,
        full: false,
        recovered_log_needs_sync: false,
    };
    if let Some(mut log) = open_access(&dir.join(LOG_NAME))? {
        // Snapshot replacement can leave the previous binary's log behind.
        if log.fill_buf()?.starts_with(legacy::LOG) {
            let id = log_generation(&mut log)?;
            state.full = id == 0 || id == generation;
        } else {
            match read_header(&mut log, LOG_MAGIC)? {
                Some((id, size)) if id == generation && size == page_size => {
                    match replay(&mut log, shard, false, &mut apply)? {
                        Some(end) => {
                            state.log_bytes = end;
                            state.recovered_log_needs_sync = true;
                        }
                        None => state.full = true,
                    }
                }
                Some((id, _)) if id != generation => {}
                _ => state.full = true,
            }
        }
    }
    Ok(Some(Recovery {
        journal: state,
        corrupt: false,
        legacy: None,
    }))
}

fn replay(
    reader: &mut impl Read,
    shard: usize,
    snapshot: bool,
    apply: &mut impl FnMut(Address, Change<'_>),
) -> io::Result<Option<u64>> {
    let mut bytes = vec![0; MAX_BODY];
    let mut pages = Vec::new();
    let mut end = HEADER as u64;
    loop {
        let mut frame = [0; FRAME_HEADER];
        match reader.read_exact(&mut frame[..1]) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
                return Ok((!snapshot).then_some(end));
            }
            Err(error) => return Err(error),
        }
        if !read_complete(reader, &mut frame[1..])? {
            return Ok(None);
        }
        let len = u32::from_le_bytes(frame[..4].try_into().unwrap()) as usize;
        let checksum = u64::from_le_bytes(frame[4..].try_into().unwrap());
        if len > MAX_BODY
            || !read_complete(reader, &mut bytes[..len])?
            || xxh3_64(&bytes[..len]) != checksum
        {
            return Ok(None);
        }
        end += (FRAME_HEADER + len) as u64;
        if len == 0 {
            return Ok((snapshot && !read_complete(reader, &mut frame[..1])?).then_some(end));
        }
        // Validate the entire frame before applying any of its groups.
        if !groups(&bytes[..len], shard, snapshot, |_, _, _| {}) {
            return Ok(None);
        }
        groups(
            &bytes[..len],
            shard,
            snapshot,
            |address, operation, entries| {
                if operation == 4 {
                    apply(
                        address,
                        Change::DeletePage(u32::from_le_bytes(entries.try_into().unwrap())),
                    );
                    return;
                }
                pages.clear();
                pages.extend(entries.chunks_exact(PAGE_BYTES).map(|entry| {
                    (
                        u32::from_le_bytes(entry[..4].try_into().unwrap()),
                        u64::from_le_bytes(entry[4..].try_into().unwrap()),
                    )
                }));
                apply(
                    address,
                    if operation == 1 {
                        Change::Replace(&pages)
                    } else {
                        Change::Merge(&pages)
                    },
                );
            },
        );
    }
}

fn groups(
    mut bytes: &[u8],
    shard: usize,
    snapshot: bool,
    mut visit: impl FnMut(Address, u8, &[u8]),
) -> bool {
    while !bytes.is_empty() {
        if bytes.len() < GROUP_HEADER {
            return false;
        }
        let raw = u64::from_le_bytes(bytes[..8].try_into().unwrap());
        let flags = bytes[8];
        let operation = flags & !2;
        if raw >> 56 != shard as u64
            || !matches!(operation, 0 | 1 | 4)
            || (snapshot && operation == 4)
        {
            return false;
        }
        let address = if flags & 2 != 0 {
            Address::Standalone(raw)
        } else if let Some(disk_id) = DiskId::from_raw(raw) {
            Address::Catalog(disk_id)
        } else {
            return false;
        };
        let count = u16::from_le_bytes(bytes[9..11].try_into().unwrap()) as usize;
        let len = if operation == 4 {
            4
        } else {
            count * PAGE_BYTES
        };
        bytes = &bytes[GROUP_HEADER..];
        if len > bytes.len() || (operation == 0 && count == 0) || (operation == 4 && count != 1) {
            return false;
        }
        visit(address, operation, &bytes[..len]);
        bytes = &bytes[len..];
    }
    true
}

pub(crate) struct Writer<'a> {
    dir: &'a Path,
    file: tokio::fs::File,
    temp: Option<tempfile::TempPath>,
    start: u64,
    end: u64,
    body: Vec<u8>,
    mode: &'a Flush,
    budget: Option<&'a BackgroundBudget>,
    slots: &'a Arc<Semaphore>,
    page_size: u32,
    generation: u64,
    initialized: bool,
    append: bool,
    damaged: bool,
    published: bool,
}

#[cfg(test)]
type TempCreateProbe = Box<dyn FnOnce() + Send>;

#[cfg(test)]
thread_local! {
    static AFTER_TEMP_CREATE: std::cell::RefCell<Option<TempCreateProbe>> =
        const { std::cell::RefCell::new(None) };
}

impl<'a> Writer<'a> {
    pub async fn open(
        dir: &'a Path,
        page_size: u32,
        state: &mut JournalState,
        full: bool,
        mode: &'a Flush,
        budget: Option<&'a BackgroundBudget>,
        slots: &'a Arc<Semaphore>,
    ) -> anyhow::Result<Self> {
        let mut generation = state.generation;
        let mut temp = None;
        let mut start = state.log_bytes;
        let initialized = !full && start == 0;
        if initialized && mode.byte_limit() < HEADER {
            return Err(io::Error::from(io::ErrorKind::Interrupted).into());
        }
        let io = mode
            .grant(budget, slots, if initialized { HEADER } else { 0 })
            .await?;
        let file = if full {
            let root = dir.to_owned();
            #[cfg(test)]
            let after_create = AFTER_TEMP_CREATE.with(|probe| probe.take());
            let (id, file, path) = mode
                .blocking(true, move |flush| {
                    let _io = io;
                    let id = next_generation(&root.join(LOG_NAME), generation)?;
                    flush.check()?;
                    let (file, path) = temporary(&root)?;
                    #[cfg(test)]
                    if let Some(probe) = after_create {
                        probe();
                    }
                    flush.check()?;
                    Ok((id, file, path))
                })
                .await?;
            generation = id;
            temp = Some(path);
            start = 0;
            tokio::fs::File::from_std(file)
        } else {
            let file = if initialized {
                // Recovery can observe a snapshot rename before its directory
                // was synced. Make that snapshot durable before retiring the
                // previous generation's log.
                mode.wait(sync_dir(dir, "before_log_directory_sync"))
                    .await??;
                mode.admit_write(HEADER)?;
                // Once publication starts, finish the rename and directory sync.
                let file = publish_log(dir, page_size, generation).await?;
                start = HEADER as u64;
                state.log_bytes = start;
                file
            } else {
                let path = dir.join(LOG_NAME);
                let opened = mode
                    .wait(tokio::fs::OpenOptions::new().write(true).open(path))
                    .await?;
                let mut file = match opened {
                    Ok(file) => file,
                    Err(error) => {
                        state.full = true;
                        return Err(error.into());
                    }
                };
                if mode.wait(file.metadata()).await??.len() != start {
                    state.full = true;
                    anyhow::bail!("page access log length changed");
                }
                mode.wait(file.seek(io::SeekFrom::Start(start))).await??;
                if state.recovered_log_needs_sync {
                    // The matching log may survive a process restart after
                    // rename but before its directory entry became durable.
                    mode.wait(sync_dir(dir, "recovered_log_directory_sync"))
                        .await??;
                    state.recovered_log_needs_sync = false;
                }
                file
            };
            drop(io);
            file
        };
        let mut writer = Self {
            dir,
            file,
            temp,
            start,
            end: start,
            body: Vec::with_capacity(FRAME_BYTES),
            mode,
            budget,
            slots,
            page_size,
            generation,
            initialized,
            append: !full,
            damaged: false,
            published: false,
        };
        if full {
            writer
                .write(&header(SNAPSHOT_MAGIC, page_size, generation))
                .await?;
        }
        Ok(writer)
    }

    pub async fn push_ages(
        &mut self,
        address: Address,
        pages: &[(u32, u64)],
    ) -> anyhow::Result<()> {
        self.push(address, pages).await
    }

    pub async fn push_tombstone(
        &mut self,
        address: Address,
        page: Option<u32>,
    ) -> anyhow::Result<()> {
        let need = if page.is_some() {
            MAX_REMOVAL_BYTES
        } else {
            GROUP_HEADER
        };
        if self.body.len() + need > MAX_BODY {
            self.frame().await?;
        }
        if let Some(page) = page {
            self.group_header(address, 4, 1);
            self.body.extend_from_slice(&page.to_le_bytes());
        } else {
            self.group_header(address, 1, 0);
        }
        Ok(())
    }

    fn group_header(&mut self, address: Address, operation: u8, count: usize) {
        let (raw, standalone) = match address {
            Address::Catalog(id) => (id.raw(), false),
            Address::Standalone(raw) => (raw, true),
        };
        self.body.extend_from_slice(&raw.to_le_bytes());
        self.body.push(operation | (u8::from(standalone) << 1));
        self.body.extend_from_slice(&(count as u16).to_le_bytes());
    }

    async fn push(&mut self, address: Address, mut pages: &[(u32, u64)]) -> anyhow::Result<()> {
        while !pages.is_empty() {
            if self.body.len() + GROUP_HEADER + PAGE_BYTES > MAX_BODY {
                self.frame().await?;
            }
            let count = pages
                .len()
                .min((MAX_BODY - self.body.len() - GROUP_HEADER) / PAGE_BYTES);
            self.group_header(address, 0, count);
            for &(page, age) in &pages[..count] {
                self.body.extend_from_slice(&page.to_le_bytes());
                self.body.extend_from_slice(&age.to_le_bytes());
            }
            pages = &pages[count..];
        }
        Ok(())
    }

    pub fn frame_capacity(&self) -> usize {
        MAX_BODY.min(self.mode.byte_limit().saturating_sub(FRAME_HEADER))
    }

    pub async fn flush_frame(&mut self) -> anyhow::Result<()> {
        if !self.body.is_empty() {
            self.frame().await?;
        }
        Ok(())
    }

    async fn frame(&mut self) -> anyhow::Result<()> {
        let body = std::mem::replace(&mut self.body, Vec::with_capacity(FRAME_BYTES));
        let mut bytes = Vec::with_capacity(FRAME_HEADER + body.len());
        bytes.extend_from_slice(&(body.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&xxh3_64(&body).to_le_bytes());
        bytes.extend_from_slice(&body);
        self.write(&bytes).await
    }

    async fn write(&mut self, bytes: &[u8]) -> anyhow::Result<()> {
        let new_end = self.end + bytes.len() as u64;
        if bytes.len() > self.mode.byte_limit() {
            return Err(io::Error::from(io::ErrorKind::Interrupted).into());
        }
        let _io = self
            .mode
            .grant(self.budget, self.slots, bytes.len())
            .await?;
        self.mode.admit_write(bytes.len())?;
        let result = async {
            self.file.write_all(bytes).await?;
            // Wait for the write before releasing the grant.
            self.file.flush().await?;
            if self.append {
                #[cfg(test)]
                {
                    crate::page_access_store::checkpoint_fault("file_sync")?;
                    crate::page_access_store::checkpoint_fault("append_rollback")?;
                }
                self.file.sync_all().await?;
            }
            Ok::<_, anyhow::Error>(())
        }
        .await;
        if let Err(error) = result {
            if self.append {
                // Truncation is part of the same admitted I/O operation.
                let rollback = async {
                    #[cfg(test)]
                    crate::page_access_store::checkpoint_fault("append_rollback")?;
                    self.file.set_len(self.end).await?;
                    self.file.sync_all().await?;
                    Ok::<_, anyhow::Error>(())
                }
                .await;
                if let Err(error) = rollback {
                    self.damaged = true;
                    tracing::warn!(%error, "rolling back page access append failed");
                }
            }
            return Err(error);
        }
        self.end = new_end;
        Ok(())
    }

    pub async fn finish(&mut self, state: &mut JournalState) -> anyhow::Result<()> {
        self.flush_frame().await?;
        if self.temp.is_some() {
            self.frame().await?; // Empty frame seals the snapshot.
            let _io = self.mode.grant(self.budget, self.slots, HEADER).await?;
            #[cfg(test)]
            crate::page_access_store::checkpoint_fault("file_sync")?;
            self.file.sync_all().await?;
            let path = self.temp.take().expect("snapshot temp");
            #[cfg(test)]
            crate::page_access_store::checkpoint_fault("rename")?;
            let target = self.dir.join(FILE_NAME);
            tokio::task::spawn_blocking(move || path.persist(target)).await??;
            sync_dir(self.dir, "directory_sync").await?;
            self.mode.admit_write(HEADER)?;
            publish_log(self.dir, self.page_size, self.generation).await?;
            *state = JournalState {
                generation: self.generation,
                snapshot_bytes: self.end,
                log_bytes: HEADER as u64,
                full: false,
                recovered_log_needs_sync: false,
            };
            self.published = true;
        }
        Ok(())
    }

    pub fn written(&self) -> usize {
        if self.append {
            (self.end - self.start) as usize + if self.initialized { HEADER } else { 0 }
        } else if self.published {
            self.end as usize + HEADER
        } else {
            0
        }
    }

    pub fn record_progress(&self, state: &mut JournalState) {
        if self.append {
            state.log_bytes = self.end;
            state.full |= self.damaged;
        }
    }
}

fn temporary(dir: &Path) -> io::Result<(File, tempfile::TempPath)> {
    tempfile::Builder::new()
        .prefix(TEMP_PREFIX)
        .tempfile_in(dir)
        .map(|temp| temp.into_parts())
}

async fn sync_dir(dir: &Path, _stage: &'static str) -> anyhow::Result<()> {
    #[cfg(test)]
    crate::page_access_store::checkpoint_fault(_stage)?;
    tokio::fs::File::open(dir).await?.sync_all().await?;
    Ok(())
}

/// A new header is published only after the corresponding snapshot is durable.
async fn publish_log(
    dir: &Path,
    page_size: u32,
    generation: u64,
) -> anyhow::Result<tokio::fs::File> {
    let root = dir.to_owned();
    let file = tokio::task::spawn_blocking(move || {
        let (mut file, temp) = temporary(&root)?;
        std::io::Write::write_all(&mut file, &header(LOG_MAGIC, page_size, generation))?;
        file.sync_all()?;
        temp.persist(root.join(LOG_NAME))?;
        Ok::<_, anyhow::Error>(file)
    })
    .await??;
    sync_dir(dir, "after_log_rename").await?;
    Ok(tokio::fs::File::from_std(file))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) fn standalone(key: &talon_core::BlockId) -> Address {
    Address::of(None, &BlockKey::new(key))
}

#[cfg(test)]
pub(crate) struct Loaded {
    pub records: std::collections::HashMap<Address, crate::page_access_store::AccessRecovery>,
    pub corrupt: bool,
    pub journal: JournalState,
}

#[cfg(test)]
pub(crate) fn load(dir: &Path, shard: usize, page_size: u32, now: u64) -> Option<Loaded> {
    let mut records =
        std::collections::HashMap::<_, crate::page_access_store::AccessRecovery>::new();
    let result = recover(dir, shard, page_size, now, |address, change| {
        let pages = match change {
            Change::Merge(pages) => pages,
            Change::Replace(pages) => {
                records.remove(&address);
                pages
            }
            Change::DeletePage(page) => {
                if let Some(block) = records.get_mut(&address) {
                    block.records.remove(&page);
                }
                return;
            }
        };
        if !pages.is_empty() {
            let block = records.entry(address).or_default();
            for &(page, age) in pages {
                if age > now {
                    block.records.remove(&page);
                    block.future += 1;
                } else {
                    block.records.insert(page, age);
                }
            }
        }
    })
    .unwrap()?;
    if result.corrupt {
        records.clear();
    } else if let Some(legacy) = result.legacy {
        records.extend(legacy.into_iter().map(|(id, ages)| (standalone(&id), ages)));
    }
    Some(Loaded {
        records,
        corrupt: result.corrupt,
        journal: result.journal,
    })
}
