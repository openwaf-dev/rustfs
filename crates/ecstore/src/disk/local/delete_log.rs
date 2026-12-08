// Copyright 2026 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Per-disk delete log: one group-committed `fdatasync` replaces the
//! per-object directory barriers of the recoverable delete fast path.
//!
//! The fast path keeps every namespace mutation of the legacy protocol (the
//! `<object>/<tx>/` journal, the data-dir marker, the `xl.meta` unlink, the
//! receipt link and the cleanup) but issues them without `fsync`. Durability
//! comes from append-only records in `.rustfs.sys/delete-log/`:
//!
//! * `INTENT` carries the exact journal (`PREPARED`), the original `xl.meta`
//!   bytes (instance identity and rollback evidence), the optional `TARGET`
//!   and the data dir. It is durable before the first mutation of the key.
//! * `COMMIT` is the receipt (quorum decision). It is durable before the disk
//!   reports the receipt as published, so before any client sees success.
//! * `DONE` (cleanup finished) and `HANDOVER` (state made durable the legacy
//!   way) end a transaction's dependence on the log.
//!
//! Group commit (LIST-REDISENO §10): appends only copy into memory; a leader
//! closes the batch under the append lock, writes it and runs one `fdatasync`
//! per touched segment. A waiter is acknowledged only by a sync that started
//! after its record was in the closed batch. A failed write or sync fails the
//! log for good (fsyncgate): no later waiter is acknowledged and nothing is
//! retried. Segments are zero-filled when created, so record writes overwrite
//! allocated blocks and `fdatasync` needs no journal commit, only a flush.
//!
//! Replay (before the disk serves) turns every live transaction back into a
//! state the legacy protocol could have left behind, with every barrier
//! honoured: `INTENT` alone becomes a prepared journal (the set decides),
//! `COMMIT` a committed journal with `xl.meta` gone, `DONE` a finished delete.
//! Everything replay writes is synced before the log is reset.
//!
//! While a transaction depends on the log, the object's metadata mutation
//! lock is tagged (`os::register_logged_delete`). Any other actor that takes
//! that lock first hands the transaction over: it syncs the transaction's
//! files and directories and logs `HANDOVER`, so legacy recovery, rollback,
//! PUT or another delete only ever see legacy-durable state.

use super::delete_recovery::{PREPARED, TARGET};
use super::*;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs::File,
    io,
    sync::Weak,
    time::{Duration, Instant},
};

const LOG_DIR: &str = "delete-log";
const SEGMENT_PREFIX: &str = "seg-";
const SEGMENT_TMP_SUFFIX: &str = ".tmp";
/// Retired segments wait under this suffix to be reused (replay ignores them).
const SEGMENT_FREE_SUFFIX: &str = ".free";
const REPLAY_STAGE_PREFIX: &str = "replay-";
const SEGMENT_MAGIC: &[u8; 8] = b"RFSDLOG\0";
pub(super) const FORMAT_VERSION: u32 = 1;
const HEADER_LEN: u64 = 4096;
const RECORD_MAGIC: u32 = 0x314c_4452; // "RDL1"
const RECORD_HEADER_LEN: usize = 4 + 4 + 8 + 8;
/// Larger intents (big inline objects) keep the legacy barriers.
pub(super) const MAX_RECORD_PAYLOAD: usize = 1 << 20;
const GROUP_MAX_RECORDS: usize = 128;
const GROUP_MAX_BYTES: usize = 4 << 20;
const CHECKPOINT_INTERVAL: Duration = Duration::from_millis(250);
const ENV_ENABLE: &str = "RUSTFS_DELETE_LOG_ENABLE";
const ENV_GROUP_WAIT: &str = "RUSTFS_DELETE_LOG_GROUP_WAIT_MICROS";
const ENV_SEGMENT_MIB: &str = "RUSTFS_DELETE_LOG_SEGMENT_MIB";

const KIND_INTENT: u8 = 1;
const KIND_COMMIT: u8 = 2;
const KIND_DONE: u8 = 3;
const KIND_HANDOVER: u8 = 4;

/// The log serves new deletes only when enabled and on Linux, where the
/// checkpoint uses `syncfs`. Replay always runs, so disabling it is safe.
pub(super) fn enabled() -> bool {
    #[cfg(test)]
    if FORCE_ENABLE.with(std::cell::Cell::get) {
        return true;
    }
    cfg!(target_os = "linux") && rustfs_utils::get_env_bool(ENV_ENABLE, false)
}

#[cfg(test)]
thread_local! {
    static FORCE_ENABLE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Disks opened afterwards on this thread (current-thread test runtimes) log their deletes.
#[cfg(test)]
pub(crate) fn force_enable_for_test(enable: bool) {
    FORCE_ENABLE.with(|force| force.set(enable));
}

fn segment_len() -> u64 {
    rustfs_utils::get_env_usize(ENV_SEGMENT_MIB, 64).clamp(1, 1024) as u64 * (1 << 20)
}

fn group_wait() -> Duration {
    Duration::from_micros(rustfs_utils::get_env_usize(ENV_GROUP_WAIT, 0).min(10_000) as u64)
}

/// What one delete appends before its first mutation.
pub(super) struct Intent<'a> {
    pub(super) transaction: Uuid,
    /// Bucket and object directories, relative to the disk's IO root.
    pub(super) bucket_dir: &'a Path,
    pub(super) object_dir: &'a Path,
    pub(super) data_dir: Option<Uuid>,
    pub(super) prepared: &'a [u8],
    pub(super) original: &'a [u8],
    pub(super) target: Option<&'a [u8]>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct OwnedIntent {
    transaction: Uuid,
    bucket_dir: PathBuf,
    object_dir: PathBuf,
    data_dir: Option<Uuid>,
    prepared: Vec<u8>,
    original: Vec<u8>,
    target: Option<Vec<u8>>,
}

/// A transaction id is per batch, so a record names its object directory too.
type TxKey = (Uuid, PathBuf);

#[derive(Debug, PartialEq, Eq)]
enum Record {
    Intent(OwnedIntent),
    Commit(TxKey),
    Done(TxKey),
    Handover(TxKey),
}

fn checksum(parts: &[&[u8]]) -> [u8; 8] {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part);
    }
    let digest = hasher.finalize();
    let mut out = [0u8; 8];
    out.copy_from_slice(&digest[..8]);
    out
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

#[cfg(unix)]
fn path_bytes(path: &Path) -> &[u8] {
    use std::os::unix::ffi::OsStrExt;
    path.as_os_str().as_bytes()
}

#[cfg(not(unix))]
fn path_bytes(path: &Path) -> &[u8] {
    path.to_str().map(str::as_bytes).unwrap_or_default()
}

#[cfg(unix)]
fn bytes_path(bytes: &[u8]) -> PathBuf {
    use std::os::unix::ffi::OsStrExt;
    PathBuf::from(std::ffi::OsStr::from_bytes(bytes))
}

#[cfg(not(unix))]
fn bytes_path(bytes: &[u8]) -> PathBuf {
    PathBuf::from(String::from_utf8_lossy(bytes).into_owned())
}

fn encode_intent(intent: &Intent<'_>) -> Vec<u8> {
    let mut out =
        Vec::with_capacity(64 + intent.prepared.len() + intent.original.len() + intent.target.map_or(0, <[u8]>::len) + 256);
    out.push(KIND_INTENT);
    out.extend_from_slice(intent.transaction.as_bytes());
    out.push(u8::from(intent.data_dir.is_some()) | (u8::from(intent.target.is_some()) << 1));
    if let Some(data_dir) = intent.data_dir {
        out.extend_from_slice(data_dir.as_bytes());
    }
    put_bytes(&mut out, path_bytes(intent.bucket_dir));
    put_bytes(&mut out, path_bytes(intent.object_dir));
    put_bytes(&mut out, intent.prepared);
    put_bytes(&mut out, intent.original);
    if let Some(target) = intent.target {
        put_bytes(&mut out, target);
    }
    out
}

fn encode_marker(kind: u8, transaction: Uuid, object_dir: &Path) -> Vec<u8> {
    let object_dir = path_bytes(object_dir);
    let mut out = Vec::with_capacity(21 + object_dir.len());
    out.push(kind);
    out.extend_from_slice(transaction.as_bytes());
    put_bytes(&mut out, object_dir);
    out
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        if self.0.len() < len {
            return None;
        }
        let (head, tail) = self.0.split_at(len);
        self.0 = tail;
        Some(head)
    }
    fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|b| b[0])
    }
    fn uuid(&mut self) -> Option<Uuid> {
        self.take(16).map(|b| Uuid::from_bytes(b.try_into().expect("16 bytes")))
    }
    fn bytes(&mut self) -> Option<&'a [u8]> {
        let len = u32::from_le_bytes(self.take(4)?.try_into().expect("4 bytes")) as usize;
        self.take(len)
    }
}

fn decode_record(payload: &[u8]) -> Option<Record> {
    let mut reader = Reader(payload);
    let kind = reader.u8()?;
    let transaction = reader.uuid()?;
    let record = match kind {
        KIND_INTENT => {
            let flags = reader.u8()?;
            let data_dir = if flags & 1 != 0 { Some(reader.uuid()?) } else { None };
            let bucket_dir = bytes_path(reader.bytes()?);
            let object_dir = bytes_path(reader.bytes()?);
            let prepared = reader.bytes()?.to_vec();
            let original = reader.bytes()?.to_vec();
            let target = if flags & 2 != 0 {
                Some(reader.bytes()?.to_vec())
            } else {
                None
            };
            Record::Intent(OwnedIntent {
                transaction,
                bucket_dir,
                object_dir,
                data_dir,
                prepared,
                original,
                target,
            })
        }
        KIND_COMMIT => Record::Commit((transaction, bytes_path(reader.bytes()?))),
        KIND_DONE => Record::Done((transaction, bytes_path(reader.bytes()?))),
        KIND_HANDOVER => Record::Handover((transaction, bytes_path(reader.bytes()?))),
        _ => return None,
    };
    reader.0.is_empty().then_some(record)
}

fn frame(seq: u64, payload: &[u8]) -> Vec<u8> {
    let len = (payload.len() as u32).to_le_bytes();
    let seq = seq.to_le_bytes();
    let mut out = Vec::with_capacity(RECORD_HEADER_LEN + payload.len());
    out.extend_from_slice(&RECORD_MAGIC.to_le_bytes());
    out.extend_from_slice(&len);
    out.extend_from_slice(&seq);
    out.extend_from_slice(&checksum(&[&len, &seq, payload]));
    out.extend_from_slice(payload);
    out
}

fn segment_header(seq: u64) -> [u8; 28] {
    let mut header = [0u8; 28];
    header[..8].copy_from_slice(SEGMENT_MAGIC);
    header[8..12].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
    header[12..20].copy_from_slice(&seq.to_le_bytes());
    let sum = checksum(&[&header[..20]]);
    header[20..].copy_from_slice(&sum);
    header
}

/// Every intact record of one segment, stopping at the first torn or stale one.
fn read_segment(bytes: &[u8], seq: u64) -> io::Result<Vec<Record>> {
    if bytes.len() < 28 || &bytes[..8] != SEGMENT_MAGIC {
        return Err(io::Error::new(ErrorKind::InvalidData, "delete log segment without header"));
    }
    let version = u32::from_le_bytes(bytes[8..12].try_into().expect("4 bytes"));
    if version != FORMAT_VERSION {
        return Err(io::Error::new(
            ErrorKind::Unsupported,
            format!("delete log format {version} is not supported by this binary"),
        ));
    }
    if bytes[20..28] != checksum(&[&bytes[..20]]) || u64::from_le_bytes(bytes[12..20].try_into().expect("8 bytes")) != seq {
        return Err(io::Error::new(ErrorKind::InvalidData, "delete log segment header mismatch"));
    }
    let mut records = Vec::new();
    let mut offset = HEADER_LEN as usize;
    while offset + RECORD_HEADER_LEN <= bytes.len() {
        let header = &bytes[offset..offset + RECORD_HEADER_LEN];
        if u32::from_le_bytes(header[..4].try_into().expect("4 bytes")) != RECORD_MAGIC {
            break;
        }
        let len = u32::from_le_bytes(header[4..8].try_into().expect("4 bytes")) as usize;
        let start = offset + RECORD_HEADER_LEN;
        if len > MAX_RECORD_PAYLOAD + 64 || start + len > bytes.len() || header[8..16] != seq.to_le_bytes() {
            break;
        }
        let payload = &bytes[start..start + len];
        if header[16..24] != checksum(&[&header[4..8], &header[8..16], payload]) {
            break;
        }
        let Some(record) = decode_record(payload) else {
            break;
        };
        records.push(record);
        offset = start + len;
    }
    Ok(records)
}

fn segment_name(seq: u64) -> String {
    format!("{SEGMENT_PREFIX}{seq:016x}")
}

fn fsync_dir(path: &Path) -> io::Result<()> {
    match File::open(path) {
        Ok(dir) => dir.sync_all(),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

fn fsync_file(path: &Path) -> io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => File::open(path)?.sync_all(),
        Ok(_) => Ok(()),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

fn read_regular(path: &Path) -> io::Result<Option<Vec<u8>>> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => std::fs::read(path).map(Some),
        Ok(_) => Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("{} is not a regular file", path.display()),
        )),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

/// Removes a real directory tree; a symlink in its place is left alone.
fn remove_tree(path: &Path) -> io::Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() => std::fs::remove_dir_all(path).map(|()| true),
        Ok(_) => Ok(false),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

fn write_synced(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = File::create(path)?;
    std::io::Write::write_all(&mut file, bytes)?;
    file.sync_all()
}

/// Relative path of plain components only.
fn safe_relative(path: &Path) -> bool {
    !path.as_os_str().is_empty() && path.components().all(|c| matches!(c, std::path::Component::Normal(_)))
}

struct Segment {
    seq: u64,
    file: Arc<File>,
}

struct Chunk {
    file: Arc<File>,
    offset: u64,
    bytes: Vec<u8>,
}

#[derive(Clone)]
struct Failure {
    kind: ErrorKind,
    message: String,
}

impl Failure {
    fn error(&self) -> io::Error {
        io::Error::new(self.kind, format!("delete log failed: {}", self.message))
    }
}

struct AppendState {
    active: Segment,
    active_end: u64,
    spare: Option<Segment>,
    /// Segments no longer appended to, with the LSN at which they were sealed.
    sealed: Vec<(u64, u64)>,
    /// Retired segments (old numbers), already zero-filled, for reuse.
    free: Vec<u64>,
    pending: Vec<Chunk>,
    pending_records: usize,
    pending_bytes: usize,
    next_lsn: u64,
    durable_lsn: u64,
    next_seq: u64,
    leader: bool,
    leader_collecting: bool,
    failed: Option<Failure>,
}

struct TxState {
    relative: PathBuf,
    bucket_dir: PathBuf,
    data_dir: Option<Uuid>,
    segment: u64,
    committed: bool,
    lock: os::MetadataMutationLockHandle,
}

#[derive(Default)]
struct Registry {
    /// Keyed by transaction and absolute object directory.
    txs: HashMap<TxKey, TxState>,
    /// Segment -> transactions whose INTENT it holds and that still depend on the log.
    open_segments: BTreeMap<u64, usize>,
}

impl Registry {
    fn close(&mut self, key: &TxKey) -> Option<TxState> {
        let state = self.txs.remove(key)?;
        if let Some(count) = self.open_segments.get_mut(&state.segment) {
            *count -= 1;
            if *count == 0 {
                self.open_segments.remove(&state.segment);
            }
        }
        Some(state)
    }
}

pub(super) struct DeleteLog {
    io_root: PathBuf,
    dir_path: PathBuf,
    root: File,
    segment_len: u64,
    group_wait: Duration,
    append: Mutex<AppendState>,
    durable: Condvar,
    batch: Condvar,
    registry: Mutex<Registry>,
    #[cfg(test)]
    syncs: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    fail_next_sync: std::sync::atomic::AtomicBool,
}

use parking_lot::{Condvar, Mutex};

/// One log per filesystem root (device, inode) and process.
type LogOwners = Mutex<HashMap<(u64, u64), Weak<DeleteLog>>>;
static OWNERS: std::sync::LazyLock<LogOwners> = std::sync::LazyLock::new(Mutex::default);

#[cfg(unix)]
fn root_identity(root: &File) -> io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let meta = root.metadata()?;
    Ok((meta.dev(), meta.ino()))
}

#[cfg(not(unix))]
fn root_identity(_root: &File) -> io::Result<(u64, u64)> {
    Err(io::Error::new(ErrorKind::Unsupported, "delete log needs unix"))
}

fn syncfs(root: &File) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        // Linux >= 5.8 reports writeback errors here.
        rustix::fs::syncfs(root).map_err(io::Error::from)
    }
    #[cfg(not(target_os = "linux"))]
    {
        // The log is only enabled on Linux; tests elsewhere rely on sync(2).
        let _ = root;
        rustix::fs::sync();
        Ok(())
    }
}

impl DeleteLog {
    /// Replays any log left by an earlier process on this disk and, if
    /// `enable`, returns the disk's log (one per filesystem root and process).
    pub(super) fn open(io_root: &Path, enable: bool) -> io::Result<Option<Arc<Self>>> {
        Self::open_with(io_root, enable, segment_len(), group_wait())
    }

    pub(super) fn open_with(
        io_root: &Path,
        enable: bool,
        segment_len: u64,
        group_wait: Duration,
    ) -> io::Result<Option<Arc<Self>>> {
        if !cfg!(unix) {
            return Ok(None);
        }
        let root = File::open(io_root)?;
        let identity = root_identity(&root)?;
        let mut owners = OWNERS.lock();
        if let Some(log) = owners.get(&identity).and_then(Weak::upgrade) {
            return Ok(enable.then_some(log));
        }
        owners.retain(|_, log| log.strong_count() != 0);
        let dir_path = io_root.join(RUSTFS_META_BUCKET).join(LOG_DIR);
        let last_seq = match std::fs::symlink_metadata(&dir_path) {
            Ok(meta) if meta.is_dir() => replay(io_root, &dir_path)?,
            Ok(_) => return Err(io::Error::new(ErrorKind::InvalidData, "delete log path is not a directory")),
            Err(err) if err.kind() == ErrorKind::NotFound => 0,
            Err(err) => return Err(err),
        };
        if !enable {
            return Ok(None);
        }
        if let Err(err) = std::fs::create_dir(&dir_path)
            && err.kind() != ErrorKind::AlreadyExists
        {
            if err.kind() != ErrorKind::NotFound {
                return Err(err);
            }
            std::fs::create_dir_all(&dir_path)?;
            fsync_dir(io_root)?;
        }
        fsync_dir(&io_root.join(RUSTFS_META_BUCKET))?;
        // Two zero-filled segments up front: rotation never waits for one.
        let active = create_segment(&dir_path, last_seq + 1, segment_len)?;
        let spare = create_segment(&dir_path, last_seq + 2, segment_len)?;
        let log = Arc::new(Self {
            io_root: io_root.to_path_buf(),
            dir_path,
            root,
            segment_len,
            group_wait,
            append: Mutex::new(AppendState {
                active,
                active_end: HEADER_LEN,
                spare: Some(spare),
                sealed: Vec::new(),
                free: Vec::new(),
                pending: Vec::new(),
                pending_records: 0,
                pending_bytes: 0,
                next_lsn: 0,
                durable_lsn: 0,
                next_seq: last_seq + 3,
                leader: false,
                leader_collecting: false,
                failed: None,
            }),
            durable: Condvar::new(),
            batch: Condvar::new(),
            registry: Mutex::new(Registry::default()),
            #[cfg(test)]
            syncs: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            fail_next_sync: std::sync::atomic::AtomicBool::new(false),
        });
        owners.insert(identity, Arc::downgrade(&log));
        let weak = Arc::downgrade(&log);
        std::thread::Builder::new()
            .name("rustfs-delete-log".to_owned())
            .spawn(move || {
                loop {
                    std::thread::sleep(CHECKPOINT_INTERVAL);
                    let Some(log) = weak.upgrade() else {
                        return;
                    };
                    log.checkpoint();
                }
            })?;
        Ok(Some(log))
    }

    /// Appends the INTENT and tags the object's metadata lock. `None` means
    /// the delete must keep the legacy barriers (record too large or no
    /// segment could be prepared); nothing was appended then.
    pub(super) fn log_intent(
        self: &Arc<Self>,
        intent: &Intent<'_>,
        lock: &os::MetadataMutationLockHandle,
    ) -> io::Result<Option<u64>> {
        if !safe_relative(intent.bucket_dir) || !intent.object_dir.starts_with(intent.bucket_dir) {
            return Ok(None);
        }
        let payload = encode_intent(intent);
        if payload.len() > MAX_RECORD_PAYLOAD {
            return Ok(None);
        }
        let mut registry = self.registry.lock();
        let mut append = self.append.lock();
        if let Some(failure) = &append.failed {
            return Err(failure.error());
        }
        let (lsn, segment) = match self.push(&mut append, &payload) {
            Ok(placed) => placed,
            Err(err) => {
                warn!(event = "delete_log", root = ?self.io_root, error = ?err, "delete log could not take a record; using fsync barriers");
                return Ok(None);
            }
        };
        drop(append);
        let object_dir = self.io_root.join(intent.object_dir);
        registry.txs.insert(
            (intent.transaction, object_dir.clone()),
            TxState {
                relative: intent.object_dir.to_path_buf(),
                bucket_dir: self.io_root.join(intent.bucket_dir),
                data_dir: intent.data_dir,
                segment,
                committed: false,
                lock: lock.clone(),
            },
        );
        *registry.open_segments.entry(segment).or_default() += 1;
        drop(registry);
        os::register_logged_delete(
            lock,
            Arc::new(PendingHandover {
                log: Arc::downgrade(self),
                transaction: intent.transaction,
                object_dir,
            }),
        );
        Ok(Some(lsn))
    }

    /// Whether the transaction still depends on the log (and if so, committed).
    pub(super) fn state(&self, transaction: Uuid, object_dir: &Path) -> Option<bool> {
        self.registry
            .lock()
            .txs
            .get(&(transaction, object_dir.to_path_buf()))
            .map(|tx| tx.committed)
    }

    /// Appends the receipt. `None`: the transaction no longer depends on the log.
    pub(super) fn log_commit(&self, transaction: Uuid, object_dir: &Path) -> io::Result<Option<u64>> {
        let mut registry = self.registry.lock();
        let Some(tx) = registry.txs.get_mut(&(transaction, object_dir.to_path_buf())) else {
            return Ok(None);
        };
        let mut append = self.append.lock();
        if let Some(failure) = &append.failed {
            return Err(failure.error());
        }
        let (lsn, _) = self.push(&mut append, &encode_marker(KIND_COMMIT, transaction, &tx.relative))?;
        tx.committed = true;
        Ok(Some(lsn))
    }

    /// The cleanup finished in the page cache. The next checkpoint makes it
    /// durable (`syncfs`) before the INTENT's segment may go.
    pub(super) fn finish(&self, transaction: Uuid, object_dir: &Path) {
        let mut registry = self.registry.lock();
        let Some(tx) = registry.close(&(transaction, object_dir.to_path_buf())) else {
            return;
        };
        let mut append = self.append.lock();
        if append.failed.is_none() {
            // Optional: without it, replay rebuilds the committed journal and
            // legacy recovery repeats the cleanup.
            let _ = self.push(&mut append, &encode_marker(KIND_DONE, transaction, &tx.relative));
        }
        drop(append);
        drop(registry);
        os::unregister_logged_delete(&tx.lock, transaction);
    }

    /// Makes the transaction's current state durable the legacy way and logs
    /// `HANDOVER`. Afterwards replay ignores it.
    pub(super) fn handover(&self, transaction: Uuid, object_dir: &Path) -> io::Result<()> {
        let key = (transaction, object_dir.to_path_buf());
        let Some((relative, bucket_dir, data_dir)) = self
            .registry
            .lock()
            .txs
            .get(&key)
            .map(|tx| (tx.relative.clone(), tx.bucket_dir.clone(), tx.data_dir))
        else {
            return Ok(());
        };
        let synced = sync_transaction_state(object_dir, &bucket_dir, transaction, data_dir);
        if let Err(err) = synced {
            self.fail(&err);
            return Err(err);
        }
        let lsn = {
            let _registry = self.registry.lock();
            let mut append = self.append.lock();
            if let Some(failure) = &append.failed {
                return Err(failure.error());
            }
            self.push(&mut append, &encode_marker(KIND_HANDOVER, transaction, &relative))?
                .0
        };
        self.wait(lsn)?;
        if let Some(tx) = self.registry.lock().close(&key) {
            os::unregister_logged_delete(&tx.lock, transaction);
        }
        Ok(())
    }

    /// Fails the log for good: a caller found the namespace in a state the
    /// log cannot vouch for (a half-built `<tx>` it could not remove).
    pub(super) fn poison(&self, err: &io::Error) {
        self.fail(err);
    }

    fn fail(&self, err: &io::Error) {
        let mut append = self.append.lock();
        if append.failed.is_none() {
            error!(event = "delete_log", root = ?self.io_root, error = ?err, "delete log failed; no further delete is acknowledged through it");
            append.failed = Some(Failure {
                kind: err.kind(),
                message: err.to_string(),
            });
        }
        self.durable.notify_all();
    }

    /// Places one record in the active segment (rotating if needed).
    fn push(&self, append: &mut AppendState, payload: &[u8]) -> io::Result<(u64, u64)> {
        let len = (RECORD_HEADER_LEN + payload.len()) as u64;
        if append.active_end + len > self.segment_len {
            let next = match append.spare.take() {
                Some(spare) => spare,
                None => {
                    let seq = append.next_seq;
                    append.next_seq += 1;
                    create_segment(&self.dir_path, seq, self.segment_len)?
                }
            };
            let sealed = std::mem::replace(&mut append.active, next);
            append.sealed.push((sealed.seq, append.next_lsn));
            append.active_end = HEADER_LEN;
            if append.active_end + len > self.segment_len {
                return Err(io::Error::new(ErrorKind::InvalidInput, "delete log record larger than a segment"));
            }
        }
        let bytes = frame(append.active.seq, payload);
        let offset = append.active_end;
        append.active_end += len;
        let file = append.active.file.clone();
        match append.pending.last_mut() {
            Some(last) if Arc::ptr_eq(&last.file, &file) && last.offset + last.bytes.len() as u64 == offset => {
                last.bytes.extend_from_slice(&bytes)
            }
            _ => append.pending.push(Chunk { file, offset, bytes }),
        }
        append.next_lsn += len;
        append.pending_records += 1;
        append.pending_bytes += len as usize;
        if append.leader_collecting && (append.pending_records >= GROUP_MAX_RECORDS || append.pending_bytes >= GROUP_MAX_BYTES) {
            self.batch.notify_one();
        }
        Ok((append.next_lsn, append.active.seq))
    }

    /// Returns once a sync that started after `lsn` was appended succeeded.
    pub(super) fn wait(&self, lsn: u64) -> io::Result<()> {
        let mut append = self.append.lock();
        loop {
            if append.durable_lsn >= lsn {
                return Ok(());
            }
            if let Some(failure) = &append.failed {
                return Err(failure.error());
            }
            if append.leader {
                self.durable.wait(&mut append);
                continue;
            }
            append.leader = true;
            if !self.group_wait.is_zero() {
                let deadline = Instant::now() + self.group_wait;
                append.leader_collecting = true;
                while append.pending_records < GROUP_MAX_RECORDS && append.pending_bytes < GROUP_MAX_BYTES {
                    if self.batch.wait_until(&mut append, deadline).timed_out() {
                        break;
                    }
                }
                append.leader_collecting = false;
            }
            // The batch closes here: later appends wait for the next sync.
            let chunks = std::mem::take(&mut append.pending);
            let target = append.next_lsn;
            append.pending_records = 0;
            append.pending_bytes = 0;
            let written = parking_lot::MutexGuard::unlocked(&mut append, || self.write_batch(&chunks));
            append.leader = false;
            match written {
                Ok(()) => append.durable_lsn = append.durable_lsn.max(target),
                Err(err) => {
                    error!(event = "delete_log", root = ?self.io_root, error = ?err, "delete log write or sync failed; no further delete is acknowledged through it");
                    append.failed = Some(Failure {
                        kind: err.kind(),
                        message: err.to_string(),
                    });
                }
            }
            self.durable.notify_all();
        }
    }

    fn write_batch(&self, chunks: &[Chunk]) -> io::Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            for chunk in chunks {
                chunk.file.write_all_at(&chunk.bytes, chunk.offset)?;
            }
        }
        #[cfg(not(unix))]
        if !chunks.is_empty() {
            return Err(io::Error::new(ErrorKind::Unsupported, "delete log needs unix"));
        }
        let mut synced: Vec<&Arc<File>> = Vec::with_capacity(2);
        for chunk in chunks {
            if synced.iter().any(|file| Arc::ptr_eq(file, &chunk.file)) {
                continue;
            }
            #[cfg(test)]
            {
                self.syncs.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if self.fail_next_sync.swap(false, std::sync::atomic::Ordering::AcqRel) {
                    return Err(io::Error::from_raw_os_error(5));
                }
            }
            chunk.file.sync_data()?;
            synced.push(&chunk.file);
        }
        Ok(())
    }

    /// Retires sealed segments whose transactions no longer depend on the
    /// log (after `syncfs`) and keeps a spare ready, reusing a retired one.
    /// Runs on its own thread: appenders and waiters never wait for it.
    fn checkpoint(&self) {
        if self.append.lock().failed.is_some() {
            return;
        }
        let retire: Vec<u64> = {
            let registry = self.registry.lock();
            let append = self.append.lock();
            let oldest_open = registry.open_segments.keys().next().copied().unwrap_or(u64::MAX);
            append
                .sealed
                .iter()
                .filter(|(seq, sealed_at)| *seq < oldest_open && *sealed_at <= append.durable_lsn)
                .map(|(seq, _)| *seq)
                .collect()
        };
        if !retire.is_empty() {
            // Their deletes' namespace changes become durable before their
            // records may go.
            if let Err(err) = syncfs(&self.root) {
                self.fail(&err);
                return;
            }
            for seq in &retire {
                let name = segment_name(*seq);
                if let Err(err) =
                    std::fs::rename(self.dir_path.join(&name), self.dir_path.join(format!("{name}{SEGMENT_FREE_SUFFIX}")))
                {
                    self.fail(&err);
                    return;
                }
            }
            if let Err(err) = fsync_dir(&self.dir_path) {
                self.fail(&err);
                return;
            }
            let mut append = self.append.lock();
            append.sealed.retain(|(seq, _)| !retire.contains(seq));
            append.free.extend(&retire);
        }
        let wanted = {
            let mut append = self.append.lock();
            (append.spare.is_none()).then(|| {
                let seq = append.next_seq;
                append.next_seq += 1;
                (seq, append.free.pop())
            })
        };
        let Some((seq, free)) = wanted else {
            return;
        };
        let prepared = match free {
            Some(old) => reuse_segment(&self.dir_path, old, seq),
            None => create_segment(&self.dir_path, seq, self.segment_len),
        };
        match prepared {
            Ok(segment) => {
                let mut append = self.append.lock();
                if append.spare.is_none() && segment.seq > append.active.seq {
                    append.spare = Some(segment);
                } else {
                    drop(append);
                    let _ = std::fs::remove_file(self.dir_path.join(segment_name(seq)));
                }
            }
            Err(err) => warn!(event = "delete_log", root = ?self.io_root, error = ?err, "delete log could not prepare a segment"),
        }
    }

    /// Makes every appended record durable (DONE is never waited for).
    #[cfg(test)]
    pub(super) fn flush_for_test(&self) {
        let lsn = self.append.lock().next_lsn;
        self.wait(lsn).expect("flush");
    }

    #[cfg(test)]
    pub(super) fn syncs_for_test(&self) -> usize {
        self.syncs.load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn fail_next_sync_for_test(&self) {
        self.fail_next_sync.store(true, std::sync::atomic::Ordering::Release);
    }

    #[cfg(test)]
    pub(super) fn segments_for_test(&self) -> Vec<u64> {
        let mut segments: Vec<u64> = std::fs::read_dir(&self.dir_path)
            .expect("log dir")
            .filter_map(|entry| {
                let name = entry.ok()?.file_name().into_string().ok()?;
                u64::from_str_radix(name.strip_prefix(SEGMENT_PREFIX)?, 16).ok()
            })
            .collect();
        segments.sort_unstable();
        segments
    }

    #[cfg(test)]
    pub(super) fn checkpoint_for_test(&self) {
        self.checkpoint();
    }
}

struct PendingHandover {
    log: Weak<DeleteLog>,
    transaction: Uuid,
    object_dir: PathBuf,
}

impl os::LoggedDeleteHandover for PendingHandover {
    fn transaction(&self) -> Uuid {
        self.transaction
    }

    fn handover(&self) -> io::Result<()> {
        match self.log.upgrade() {
            Some(log) => log.handover(self.transaction, &self.object_dir),
            // The disk was closed: the next open replays the transaction.
            None => Ok(()),
        }
    }
}

/// Syncs every file and directory the fast path may have touched for the
/// transaction, so the state is what the legacy barriers would have left.
fn sync_transaction_state(object_dir: &Path, bucket_dir: &Path, transaction: Uuid, data_dir: Option<Uuid>) -> io::Result<()> {
    let tx_dir = object_dir.join(transaction.to_string());
    for name in [PREPARED, STORAGE_FORMAT_FILE_BACKUP, TARGET, DELETE_QUORUM_COMMITTED_FILE] {
        fsync_file(&tx_dir.join(name))?;
    }
    fsync_dir(&tx_dir)?;
    if let Some(data_dir) = data_dir {
        let data_path = object_dir.join(data_dir.to_string());
        for prefix in [RESERVED_DELETE_DATA_DIR_MARKER_PREFIX, RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX] {
            fsync_file(&data_path.join(format!("{prefix}{transaction}")))?;
        }
        fsync_dir(&data_path)?;
    }
    fsync_file(&object_dir.join(STORAGE_FORMAT_FILE))?;
    for dir in object_dir.ancestors().take_while(|dir| dir.starts_with(bucket_dir)) {
        fsync_dir(dir)?;
    }
    Ok(())
}

/// A retired segment gets a new number: only its header is rewritten. Its
/// old records carry the old number, so replay stops at the first of them.
fn reuse_segment(dir: &Path, old: u64, seq: u64) -> io::Result<Segment> {
    let free = dir.join(format!("{}{SEGMENT_FREE_SUFFIX}", segment_name(old)));
    let name = segment_name(seq);
    let tmp = dir.join(format!("{name}{SEGMENT_TMP_SUFFIX}"));
    std::fs::rename(&free, &tmp)?;
    let file = std::fs::OpenOptions::new().read(true).write(true).open(&tmp)?;
    #[cfg(unix)]
    std::os::unix::fs::FileExt::write_all_at(&file, &segment_header(seq), 0)?;
    file.sync_data()?;
    std::fs::rename(&tmp, dir.join(&name))?;
    fsync_dir(dir)?;
    Ok(Segment {
        seq,
        file: Arc::new(file),
    })
}

fn create_segment(dir: &Path, seq: u64, len: u64) -> io::Result<Segment> {
    let name = segment_name(seq);
    let tmp = dir.join(format!("{name}{SEGMENT_TMP_SUFFIX}"));
    let _ = std::fs::remove_file(&tmp);
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&tmp)?;
    let filled = (|| -> io::Result<()> {
        // Zero-fill: later record writes overwrite allocated blocks, so their
        // fdatasync is a data write plus flush, without a journal commit.
        let zeros = vec![0u8; 1 << 20];
        let mut written = 0u64;
        while written < len {
            let n = zeros.len().min((len - written) as usize);
            std::io::Write::write_all(&mut &file, &zeros[..n])?;
            written += n as u64;
        }
        #[cfg(unix)]
        std::os::unix::fs::FileExt::write_all_at(&file, &segment_header(seq), 0)?;
        file.sync_all()?;
        std::fs::rename(&tmp, dir.join(&name))?;
        fsync_dir(dir)
    })();
    if let Err(err) = filled {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    Ok(Segment {
        seq,
        file: Arc::new(file),
    })
}

#[derive(Default)]
struct ReplayTx {
    intent: Option<OwnedIntent>,
    committed: bool,
    done: bool,
    handed_over: bool,
}

/// Applies every segment in `dir`, syncs the result and empties the log.
/// Returns the highest segment number seen.
fn replay(io_root: &Path, dir: &Path) -> io::Result<u64> {
    let mut segments = Vec::new();
    let mut leftovers = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if let Some(seq) = name
            .strip_prefix(SEGMENT_PREFIX)
            .filter(|rest| rest.len() == 16)
            .and_then(|hex| u64::from_str_radix(hex, 16).ok())
        {
            segments.push(seq);
        } else if name.starts_with(SEGMENT_PREFIX) || name.starts_with(REPLAY_STAGE_PREFIX) {
            leftovers.push(entry.path());
        }
    }
    segments.sort_unstable();
    let mut txs: HashMap<TxKey, ReplayTx> = HashMap::new();
    let mut order: Vec<TxKey> = Vec::new();
    let mut last_for_key: HashMap<PathBuf, Uuid> = HashMap::new();
    for seq in &segments {
        let bytes = std::fs::read(dir.join(segment_name(*seq)))?;
        for record in read_segment(&bytes, *seq)? {
            match record {
                Record::Intent(intent) => {
                    let key = (intent.transaction, intent.object_dir.clone());
                    last_for_key.insert(intent.object_dir.clone(), intent.transaction);
                    let entry = txs.entry(key.clone()).or_default();
                    if entry.intent.is_none() {
                        order.push(key);
                    }
                    entry.intent = Some(intent);
                }
                Record::Commit(tx) => txs.entry(tx).or_default().committed = true,
                Record::Done(tx) => txs.entry(tx).or_default().done = true,
                Record::Handover(tx) => txs.entry(tx).or_default().handed_over = true,
            }
        }
    }
    let mut touched = BTreeSet::new();
    let (mut finished, mut committed, mut prepared) = (0usize, 0usize, 0usize);
    for key in order {
        let transaction = key.0;
        let tx = &txs[&key];
        let Some(intent) = tx.intent.as_ref() else {
            continue;
        };
        if tx.handed_over || !safe_relative(&intent.bucket_dir) || !intent.object_dir.starts_with(&intent.bucket_dir) {
            continue;
        }
        if tx.done {
            finish_transaction(io_root, intent, &mut touched)?;
            finished += 1;
        } else if tx.committed {
            // A newer instance means the cleanup ran (it needs every disk's
            // receipt) and the key moved on: only this instance's dirs remain.
            if rebuild_transaction(io_root, dir, intent, true, &mut touched)? {
                committed += 1;
            } else {
                finish_transaction(io_root, intent, &mut touched)?;
                finished += 1;
            }
        } else if last_for_key.get(&intent.object_dir) == Some(&transaction)
            && rebuild_transaction(io_root, dir, intent, false, &mut touched)?
        {
            prepared += 1;
        }
    }
    // Deepest first is not required: every directory is synced before the log goes.
    for path in &touched {
        fsync_dir(path)?;
    }
    for seq in &segments {
        std::fs::remove_file(dir.join(segment_name(*seq)))?;
    }
    for path in leftovers {
        if path.is_dir() {
            let _ = std::fs::remove_dir_all(&path);
        } else {
            let _ = std::fs::remove_file(&path);
        }
    }
    fsync_dir(dir)?;
    if committed + prepared > 0 {
        // Deletes were in flight at an unclean stop; recovery settles them.
        warn!(event = "delete_log", root = ?io_root, finished, committed, prepared, "delete log replayed");
    } else if !segments.is_empty() {
        info!(event = "delete_log", root = ?io_root, finished, "delete log replayed");
    }
    Ok(segments.last().copied().unwrap_or(0))
}

/// `DONE`: the cleanup ran, so every disk held a durable receipt. Repeat it,
/// touching only this instance (exact `xl.meta` bytes, its own UUID dirs).
fn finish_transaction(io_root: &Path, intent: &OwnedIntent, touched: &mut BTreeSet<PathBuf>) -> io::Result<()> {
    let bucket = io_root.join(&intent.bucket_dir);
    let object = io_root.join(&intent.object_dir);
    let xl = object.join(STORAGE_FORMAT_FILE);
    if read_regular(&xl)?.as_deref() == Some(intent.original.as_slice()) {
        match &intent.target {
            None => std::fs::remove_file(&xl)?,
            Some(target) => replace_metadata(&object, target)?,
        }
        touched.insert(object.clone());
    }
    if let Some(data_dir) = intent.data_dir
        && remove_tree(&object.join(data_dir.to_string()))?
    {
        touched.insert(object.clone());
    }
    if remove_tree(&object.join(intent.transaction.to_string()))? {
        touched.insert(object.clone());
    }
    if intent.target.is_none() {
        for dir in object
            .ancestors()
            .take_while(|dir| *dir != bucket && dir.starts_with(&bucket))
        {
            match std::fs::remove_dir(dir) {
                Ok(()) => {
                    touched.remove(dir);
                    if let Some(parent) = dir.parent() {
                        touched.insert(parent.to_path_buf());
                    }
                }
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(_) => break,
            }
        }
    }
    Ok(())
}

/// `INTENT` (with or without `COMMIT`): rebuild the legacy journal with every
/// barrier honoured. A committed one also loses its original `xl.meta`.
/// Returns false when the key no longer holds this instance.
fn rebuild_transaction(
    io_root: &Path,
    log_dir: &Path,
    intent: &OwnedIntent,
    committed: bool,
    touched: &mut BTreeSet<PathBuf>,
) -> io::Result<bool> {
    let object = io_root.join(&intent.object_dir);
    if !std::fs::symlink_metadata(&object).is_ok_and(|meta| meta.is_dir()) {
        warn!(event = "delete_log", object = ?object, transaction = %intent.transaction, "delete log replay: object directory is gone");
        return Ok(false);
    }
    let xl = object.join(STORAGE_FORMAT_FILE);
    let current = read_regular(&xl)?;
    let holds_instance = match current.as_deref() {
        None => true,
        Some(bytes) => bytes == intent.original.as_slice() || intent.target.as_deref() == Some(bytes),
    };
    if !holds_instance {
        warn!(event = "delete_log", object = ?object, transaction = %intent.transaction, "delete log replay: newer metadata, transaction left to recovery");
        return Ok(false);
    }
    let stage = log_dir.join(format!("{REPLAY_STAGE_PREFIX}{}", intent.transaction));
    remove_tree(&stage)?;
    std::fs::create_dir(&stage)?;
    write_synced(&stage.join(PREPARED), &intent.prepared)?;
    write_synced(&stage.join(STORAGE_FORMAT_FILE_BACKUP), &intent.original)?;
    if let Some(target) = &intent.target {
        write_synced(&stage.join(TARGET), target)?;
    }
    if committed {
        // The fast path's receipt is a link to the PREPARED inode.
        std::fs::hard_link(stage.join(PREPARED), stage.join(DELETE_QUORUM_COMMITTED_FILE))?;
    }
    fsync_dir(&stage)?;
    let tx_dir = object.join(intent.transaction.to_string());
    remove_tree(&tx_dir)?;
    std::fs::rename(&stage, &tx_dir)?;
    touched.insert(log_dir.to_path_buf());
    touched.insert(object.clone());
    if committed && current.as_deref() == Some(intent.original.as_slice()) {
        match &intent.target {
            None => std::fs::remove_file(&xl)?,
            Some(target) => replace_metadata(&object, target)?,
        }
    }
    if let Some(data_dir) = intent.data_dir {
        let data_path = object.join(data_dir.to_string());
        if std::fs::symlink_metadata(&data_path).is_ok_and(|meta| meta.is_dir()) {
            let reserved = data_path.join(format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{}", intent.transaction));
            let recovery = data_path.join(format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}{}", intent.transaction));
            if !reserved.exists() && !recovery.exists() {
                write_synced(&reserved, &[])?;
            }
            fsync_file(&reserved)?;
            fsync_file(&recovery)?;
            touched.insert(data_path);
        }
    }
    Ok(true)
}

fn replace_metadata(object: &Path, bytes: &[u8]) -> io::Result<()> {
    let tmp = object.join(format!("{STORAGE_FORMAT_FILE}.{}.replay", Uuid::new_v4()));
    write_synced(&tmp, bytes)?;
    if let Err(err) = std::fs::rename(&tmp, object.join(STORAGE_FORMAT_FILE)) {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn intent_for<'a>(transaction: Uuid, object_dir: &'a Path, prepared: &'a [u8], original: &'a [u8]) -> Intent<'a> {
        Intent {
            transaction,
            bucket_dir: Path::new("bucket"),
            object_dir,
            data_dir: None,
            prepared,
            original,
            target: None,
        }
    }

    #[test]
    fn delete_log_records_round_trip_and_stop_at_a_torn_tail() {
        let data_dir = Uuid::new_v4();
        let intent = Intent {
            transaction: Uuid::new_v4(),
            bucket_dir: Path::new("bucket"),
            object_dir: Path::new("bucket/a/b"),
            data_dir: Some(data_dir),
            prepared: b"{\"journal\":1}",
            original: b"xl-original",
            target: Some(b"xl-target"),
        };
        let mut segment = vec![0u8; HEADER_LEN as usize];
        segment[..28].copy_from_slice(&segment_header(7));
        segment.extend_from_slice(&frame(7, &encode_intent(&intent)));
        segment.extend_from_slice(&frame(7, &encode_marker(KIND_COMMIT, intent.transaction, intent.object_dir)));
        let intact = segment.len();
        segment.extend_from_slice(&frame(7, &encode_marker(KIND_DONE, intent.transaction, intent.object_dir)));
        let records = read_segment(&segment, 7).expect("segment");
        assert_eq!(records.len(), 3);
        assert_eq!(
            records[0],
            Record::Intent(OwnedIntent {
                transaction: intent.transaction,
                bucket_dir: "bucket".into(),
                object_dir: "bucket/a/b".into(),
                data_dir: Some(data_dir),
                prepared: intent.prepared.to_vec(),
                original: intent.original.to_vec(),
                target: Some(b"xl-target".to_vec()),
            })
        );
        // A torn last record and a stale record of another segment number are not replayed.
        segment[intact + RECORD_HEADER_LEN] ^= 1;
        assert_eq!(read_segment(&segment, 7).expect("segment").len(), 2);
        let mut stale = segment[..intact].to_vec();
        stale.extend_from_slice(&frame(6, &encode_marker(KIND_DONE, intent.transaction, intent.object_dir)));
        assert_eq!(read_segment(&stale, 7).expect("segment").len(), 2);
        // A future format is refused rather than ignored.
        let mut future = segment.clone();
        future[8..12].copy_from_slice(&2u32.to_le_bytes());
        assert_eq!(read_segment(&future, 7).expect_err("future").kind(), ErrorKind::Unsupported);
    }

    #[test]
    fn delete_log_group_commit_acknowledges_only_after_a_later_sync() {
        let temp = tempfile::tempdir().expect("root");
        let log = DeleteLog::open_with(temp.path(), true, 1 << 20, Duration::ZERO)
            .expect("open")
            .expect("enabled");
        let lock = os::lookup_metadata_mutation_lock(&temp.path().join("bucket/a"));
        let object = Path::new("bucket/a");
        let first = log
            .log_intent(&intent_for(Uuid::new_v4(), object, b"p", b"o"), &lock)
            .expect("append")
            .expect("logged");
        assert_eq!(log.syncs_for_test(), 0, "appending does not sync");
        log.wait(first).expect("durable");
        let after_first = log.syncs_for_test();
        assert_eq!(after_first, 1);
        log.wait(first).expect("already durable");
        assert_eq!(log.syncs_for_test(), after_first, "a durable record needs no new sync");

        // Many concurrent appenders share syncs, and each one is acknowledged
        // only by a sync of a batch that already held its record.
        let threads: Vec<_> = (0..64)
            .map(|_| {
                let log = log.clone();
                let lock = lock.clone();
                std::thread::spawn(move || {
                    let tx = Uuid::new_v4();
                    let lsn = log
                        .log_intent(&intent_for(tx, Path::new("bucket/a"), b"p", b"o"), &lock)
                        .expect("append")
                        .expect("logged");
                    log.wait(lsn).expect("durable");
                    assert!(log.append.lock().durable_lsn >= lsn);
                })
            })
            .collect();
        for thread in threads {
            thread.join().expect("appender");
        }
        assert!(log.syncs_for_test() - after_first <= 64);

        // A failed sync fails the batch and every later waiter: no retry.
        let doomed = log
            .log_intent(&intent_for(Uuid::new_v4(), object, b"p", b"o"), &lock)
            .expect("append")
            .expect("logged");
        log.fail_next_sync_for_test();
        assert!(log.wait(doomed).is_err());
        let syncs = log.syncs_for_test();
        assert!(log.wait(doomed).is_err(), "the failed batch is never acknowledged later");
        assert!(
            log.log_intent(&intent_for(Uuid::new_v4(), object, b"p", b"o"), &lock)
                .is_err()
        );
        assert_eq!(log.syncs_for_test(), syncs, "nothing is synced again after a failure");
    }

    #[test]
    fn delete_log_reused_segment_never_replays_its_previous_records() {
        let temp = tempfile::tempdir().expect("dir");
        let segment = create_segment(temp.path(), 1, HEADER_LEN + 8192).expect("segment");
        let tx = Uuid::new_v4();
        let old = frame(1, &encode_marker(KIND_COMMIT, tx, Path::new("bucket/a-long-object-name")));
        std::os::unix::fs::FileExt::write_all_at(&*segment.file, &old, HEADER_LEN).expect("old record");
        drop(segment);
        std::fs::rename(
            temp.path().join(segment_name(1)),
            temp.path().join(format!("{}{SEGMENT_FREE_SUFFIX}", segment_name(1))),
        )
        .expect("retire");
        let reused = reuse_segment(temp.path(), 1, 5).expect("reuse");
        let read = || std::fs::read(temp.path().join(segment_name(5))).expect("segment");
        assert!(read_segment(&read(), 5).expect("header").is_empty(), "old records are stale");
        // A shorter new record over the old one: only the new one replays.
        let new = frame(5, &encode_marker(KIND_DONE, tx, Path::new("b/c")));
        assert!(new.len() < old.len());
        std::os::unix::fs::FileExt::write_all_at(&*reused.file, &new, HEADER_LEN).expect("new record");
        assert_eq!(read_segment(&read(), 5).expect("header"), vec![Record::Done((tx, PathBuf::from("b/c")))]);
    }

    #[test]
    fn delete_log_rotates_and_drops_only_segments_without_live_transactions() {
        let temp = tempfile::tempdir().expect("root");
        let segment_len = HEADER_LEN + 4096;
        let log = DeleteLog::open_with(temp.path(), true, segment_len, Duration::ZERO)
            .expect("open")
            .expect("enabled");
        let lock = os::lookup_metadata_mutation_lock(&temp.path().join("bucket/a"));
        let body = vec![7u8; 1500];
        let live = Uuid::new_v4();
        let lsn = log
            .log_intent(&intent_for(live, Path::new("bucket/a"), &body, b"o"), &lock)
            .expect("append")
            .expect("logged");
        log.wait(lsn).expect("durable");
        let first = log.segments_for_test()[0];
        for _ in 0..6 {
            let tx = Uuid::new_v4();
            let lsn = log
                .log_intent(&intent_for(tx, Path::new("bucket/a"), &body, b"o"), &lock)
                .expect("append")
                .expect("logged");
            log.wait(lsn).expect("durable");
            log.finish(tx, &temp.path().join("bucket/a"));
        }
        log.checkpoint_for_test();
        assert!(log.segments_for_test().contains(&first), "a live INTENT keeps its segment");
        log.handover(live, &temp.path().join("bucket/a")).expect("handover");
        log.checkpoint_for_test();
        let segments = log.segments_for_test();
        assert!(!segments.contains(&first), "segments: {segments:?}");
        assert!(log.state(live, &temp.path().join("bucket/a")).is_none());
    }
}
