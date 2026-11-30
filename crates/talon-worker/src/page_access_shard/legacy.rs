//! Upgrade reader for identity-keyed shard checkpoints.
use super::{read_complete, FILE_NAME, LOG_NAME};
use crate::page_access_store::{AccessRecovery, PageAccessStore};
use crate::page_lifecycle::disk_shard;
use std::{collections::HashMap, fs::File, io::Read, path::Path};
use talon_core::BlockId;
use xxhash_rust::xxh3::xxh3_64;

const SNAPSHOT: &[u8; 8] = b"TLNSHR01";
const WRAPPER: &[u8; 8] = b"TLNSHR02";
pub(super) const LOG: &[u8; 8] = b"TLNPAL01";
const MAX_BYTES: usize = 64 << 20;

pub(super) fn is_snapshot(bytes: &[u8]) -> bool {
    bytes.starts_with(SNAPSHOT) || bytes.starts_with(WRAPPER)
}

pub(super) struct Legacy {
    pub generation: u64,
    pub records: HashMap<BlockId, AccessRecovery>,
}

pub(super) fn recover(
    dir: &Path,
    mut snapshot: impl Read,
    shard: usize,
    page_size: u32,
    now: u64,
) -> anyhow::Result<Legacy> {
    let mut bytes = Vec::new();
    snapshot
        .by_ref()
        .take(MAX_BYTES as u64 + 17)
        .read_to_end(&mut bytes)?;
    let (generation, body) = if bytes.starts_with(WRAPPER) {
        anyhow::ensure!(bytes.len() >= 40, "truncated snapshot wrapper");
        let generation = u64::from_le_bytes(bytes[8..16].try_into()?);
        anyhow::ensure!(generation != 0, "invalid snapshot generation");
        (generation, &bytes[16..])
    } else {
        (0, bytes.as_slice())
    };
    anyhow::ensure!(
        (24..=MAX_BYTES).contains(&body.len()),
        "invalid snapshot length"
    );
    let (body, checksum) = body.split_at(body.len() - 8);
    anyhow::ensure!(
        body.starts_with(SNAPSHOT)
            && u32::from_le_bytes(body[8..12].try_into()?) == page_size
            && xxh3_64(body) == u64::from_le_bytes(checksum.try_into()?),
        "invalid legacy snapshot"
    );
    let count = u32::from_le_bytes(body[12..16].try_into()?);
    let mut input = &body[16..];
    let mut records = HashMap::new();
    for _ in 0..count {
        let (len, rest) = input
            .split_first_chunk::<4>()
            .ok_or_else(|| anyhow::anyhow!("missing record length"))?;
        let (record, rest) = rest
            .split_at_checked(u32::from_le_bytes(*len) as usize)
            .ok_or_else(|| anyhow::anyhow!("truncated snapshot record"))?;
        let (id, mut ages) = decode_record(record, shard, page_size, now)?;
        ages.future_pages = Vec::new();
        anyhow::ensure!(
            records.insert(id, ages).is_none(),
            "duplicate snapshot block"
        );
        input = rest;
    }
    anyhow::ensure!(input.is_empty(), "trailing snapshot data");
    drop(bytes);
    if generation != 0 {
        replay_log(dir, generation, shard, page_size, now, &mut records)?;
    }
    Ok(Legacy {
        generation,
        records,
    })
}

fn replay_log(
    dir: &Path,
    generation: u64,
    shard: usize,
    page_size: u32,
    now: u64,
    records: &mut HashMap<BlockId, AccessRecovery>,
) -> anyhow::Result<()> {
    let mut log = match super::open_access(&dir.join(LOG_NAME))? {
        Some(log) => log,
        None => return Ok(()),
    };
    let mut header = [0; 16];
    if !read_complete(&mut log, &mut header)?
        || &header[..8] != LOG
        || u64::from_le_bytes(header[8..].try_into()?) != generation
    {
        return Ok(());
    }
    anyhow::ensure!(
        File::metadata(log.get_ref())?.len() <= (2 * MAX_BYTES + 16) as u64,
        "legacy log exceeds format limit"
    );
    let mut body = Vec::new();
    let mut frame = [0; 12];
    while read_complete(&mut log, &mut frame)? {
        let len = u32::from_le_bytes(frame[..4].try_into()?) as usize;
        anyhow::ensure!(
            (49..=MAX_BYTES).contains(&len),
            "invalid legacy log frame length"
        );
        body.resize(len, 0);
        if !read_complete(&mut log, &mut body)? {
            break;
        }
        anyhow::ensure!(
            xxh3_64(&body) == u64::from_le_bytes(frame[4..].try_into()?) && body[0] <= 1,
            "invalid legacy log frame"
        );
        let (id, mut change) = decode_record(&body[1..], shard, page_size, now)?;
        let future_pages = std::mem::take(&mut change.future_pages);
        if body[0] == 1 {
            if change.records.is_empty() && change.future == 0 {
                records.remove(&id);
            } else {
                records.insert(id, change);
            }
        } else {
            let record = records.entry(id).or_default();
            for page in future_pages {
                record.records.remove(&page);
            }
            record.records.extend(change.records);
            record.future += change.future;
        }
    }
    Ok(())
}

fn decode_record(
    bytes: &[u8],
    shard: usize,
    page_size: u32,
    now: u64,
) -> anyhow::Result<(BlockId, AccessRecovery)> {
    anyhow::ensure!(bytes.len() >= 48, "truncated legacy record");
    let len = u32::from_le_bytes(bytes[12..16].try_into()?) as usize;
    let identity = bytes[16..]
        .get(..len)
        .ok_or_else(|| anyhow::anyhow!("truncated legacy block identity"))?;
    let id: BlockId = serde_json::from_slice(identity)?;
    anyhow::ensure!(disk_shard(&id) == shard, "legacy block in wrong shard");
    let ages = PageAccessStore::decode_bytes(bytes, &id, page_size, now)?;
    Ok((id, ages))
}

pub(super) fn load(
    dir: &Path,
    snapshot: impl Read,
    shard: usize,
    page_size: u32,
    now: u64,
) -> std::io::Result<Option<Legacy>> {
    match recover(dir, snapshot, shard, page_size, now) {
        Ok(recovery) => Ok(Some(recovery)),
        Err(error) => match error.downcast::<std::io::Error>() {
            Ok(error) => Err(error),
            Err(error) => {
                tracing::warn!(path = %dir.join(FILE_NAME).display(), %error, "invalid legacy access checkpoint");
                Ok(None)
            }
        },
    }
}
