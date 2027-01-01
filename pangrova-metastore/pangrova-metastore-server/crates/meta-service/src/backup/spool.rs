//! Temporary bounded proof bytes, never authority. Every reservation belongs
//! to one independently authenticated current original scope and is dropped
//! with the last open descriptor, including timeout/cancellation.
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};
pub(super) const CAPTURED_CONTROL: usize = WITNESS_CHUNK_BYTES + 4096;
pub(super) fn witness_limits() -> PathReadLimits {
    PathReadLimits {
        max_page_reads: meta_protocol::index::DEPTH + 1,
        max_total_bytes: (meta_protocol::index::DEPTH as u64 + 1)
            * meta_protocol::index::pages::MAX_PAGE_BYTES as u64,
    }
}
pub const WITNESS_CHUNK_BYTES: usize = 64 * 1024;
pub const MAX_CANONICAL_WITNESS_BYTES: u64 = (meta_protocol::index::DEPTH as u64 + 1)
    * meta_protocol::index::pages::MAX_PAGE_BYTES as u64
    + 34
    + 7 * (meta_protocol::index::DEPTH as u64 + 1);
pub const MAX_CANONICAL_ADMISSION_SPOOL_BYTES: u64 = MAX_CANONICAL_WITNESS_BYTES
    + meta_protocol::receipt::admission::MAX_COLD_RECEIPT_INTENT_BYTES as u64;
fn invalid(s: &'static str) -> io::Error {
    io::Error::other(s)
}
struct Quota {
    used: u64,
    by_scope: BTreeMap<Vec<u8>, u64>,
}
pub struct WitnessSpoolPool {
    root: PathBuf,
    maximum: u64,
    total: u64,
    per_scope: u64,
    quota: Mutex<Quota>,
    sequence: AtomicU64,
}
impl WitnessSpoolPool {
    pub fn new(root: &Path, maximum: u64, total: u64, per_scope: u64) -> io::Result<Arc<Self>> {
        if maximum == 0
            || maximum > MAX_CANONICAL_WITNESS_BYTES
            || per_scope < maximum
            || total < per_scope
            || total > 16 * MAX_CANONICAL_ADMISSION_SPOOL_BYTES
            || !root.is_absolute()
            || std::fs::canonicalize(root)? != root
        {
            return Err(invalid("invalid bounded captured witness spool quotas"));
        }
        let metadata = std::fs::symlink_metadata(root)?;
        if !metadata.is_dir() || metadata.file_type().is_symlink() {
            return Err(invalid("captured witness root must be an actual directory"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if metadata.permissions().mode() & 0o022 != 0 {
                return Err(invalid(
                    "captured witness storage root is writable by another principal",
                ));
            }
        }
        Ok(Arc::new(Self {
            root: root.to_owned(),
            maximum,
            total,
            per_scope,
            quota: Mutex::new(Quota {
                used: 0,
                by_scope: BTreeMap::new(),
            }),
            sequence: AtomicU64::new(0),
        }))
    }
    pub fn max_per_witness(&self) -> u64 {
        self.maximum
    }
    pub fn reserve(
        self: &Arc<Self>,
        scope: &[u8],
        bytes: u64,
        signed_cap: u64,
    ) -> io::Result<WitnessSpool> {
        if scope.is_empty()
            || scope.len() > 128
            || bytes == 0
            || bytes > self.maximum
            || bytes > signed_cap
        {
            return Err(invalid(
                "captured witness exceeds exact signed/local proof bound",
            ));
        }
        let reservation = self.reserve_charge(scope, bytes)?;
        self.open_section(bytes, reservation)
    }
    fn reserve_charge(self: &Arc<Self>, scope: &[u8], bytes: u64) -> io::Result<Arc<Reservation>> {
        if scope.is_empty() || scope.len() > 128 || bytes == 0 {
            return Err(invalid("invalid original proof scope or charge"));
        }
        let mut quota = self
            .quota
            .lock()
            .map_err(|_| invalid("captured witness quota poisoned"))?;
        let current = quota.by_scope.get(scope).copied().unwrap_or(0);
        let used = quota
            .used
            .checked_add(bytes)
            .filter(|v| *v <= self.total)
            .ok_or_else(|| invalid("global captured witness spool quota exhausted"))?;
        let scoped = current
            .checked_add(bytes)
            .filter(|v| *v <= self.per_scope)
            .ok_or_else(|| invalid("scope captured witness spool quota exhausted"))?;
        quota.used = used;
        quota.by_scope.insert(scope.to_vec(), scoped);
        drop(quota);
        Ok(Arc::new(Reservation {
            pool: self.clone(),
            scope: scope.to_vec(),
            bytes,
        }))
    }
    fn open_section(&self, bytes: u64, reservation: Arc<Reservation>) -> io::Result<WitnessSpool> {
        let seq = self
            .sequence
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| v.checked_add(1))
            .map_err(|_| invalid("captured witness sequence exhausted"))?;
        let path = self
            .root
            .join(format!(".pangrova-witness-{}-{seq}", std::process::id()));
        let mut options = OpenOptions::new();
        options.create_new(true).read(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(&path)?;
        // Same private anonymous original proof storage. Even if the second
        // section fails to open, every opened descriptor and shared charge drops.
        std::fs::remove_file(&path)?;
        Ok(WitnessSpool {
            file: Arc::new(file),
            reservation,
            expected: bytes,
            written: 0,
            hash: Sha256::new(),
        })
    }
    /// One atomic existing global+scope reservation for two disjoint sections.
    /// The entire combined charge remains until the last actual reader closes;
    /// neither section can acquire the other's quota after starting I/O.
    pub fn reserve_admission(
        self: &Arc<Self>,
        scope: &[u8],
        intent_bytes: u64,
        witness_bytes: u64,
        intent_cap: u64,
        witness_cap: u64,
    ) -> io::Result<(WitnessSpool, WitnessSpool)> {
        let max_intent = meta_protocol::receipt::admission::MAX_COLD_RECEIPT_INTENT_BYTES as u64;
        if intent_bytes == 0
            || intent_bytes > intent_cap
            || intent_bytes > max_intent
            || witness_bytes < 34
            || witness_bytes > witness_cap
            || witness_bytes > self.maximum
        {
            return Err(invalid(
                "original admission intent/witness section exceeds exact selected bound",
            ));
        }
        let total = intent_bytes
            .checked_add(witness_bytes)
            .filter(|v| *v <= MAX_CANONICAL_ADMISSION_SPOOL_BYTES)
            .ok_or_else(|| invalid("combined original admission charge overflow"))?;
        let charge = self.reserve_charge(scope, total)?;
        let intent = self.open_section(intent_bytes, charge.clone())?;
        let witness = self.open_section(witness_bytes, charge)?;
        Ok((intent, witness))
    }
}
struct Reservation {
    pool: Arc<WitnessSpoolPool>,
    scope: Vec<u8>,
    bytes: u64,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        if let Ok(mut q) = self.pool.quota.lock() {
            if let Some(old) = q.by_scope.get(&self.scope).copied() {
                if let Some(left) = old.checked_sub(self.bytes) {
                    if left == 0 {
                        q.by_scope.remove(&self.scope);
                    } else {
                        q.by_scope.insert(self.scope.clone(), left);
                    }
                    if let Some(used) = q.used.checked_sub(self.bytes) {
                        q.used = used;
                    }
                }
            }
        }
    }
}
pub struct WitnessSpool {
    file: Arc<File>,
    reservation: Arc<Reservation>,
    expected: u64,
    written: u64,
    hash: Sha256,
}
impl WitnessSpool {
    pub fn append(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        if offset != self.written
            || bytes.is_empty()
            || bytes.len() > WITNESS_CHUNK_BYTES
            || self
                .written
                .checked_add(bytes.len() as u64)
                .is_none_or(|v| v > self.expected)
        {
            return Err(invalid("invalid ordered captured witness frame"));
        }
        (&*self.file).write_all(bytes)?;
        self.hash.update(bytes);
        self.written += bytes.len() as u64;
        Ok(())
    }
    pub fn finish(self, expected_sha: [u8; 32]) -> io::Result<Arc<SealedWitness>> {
        let actual: [u8; 32] = self.hash.finalize().into();
        if self.written != self.expected || actual != expected_sha {
            return Err(invalid("captured witness exact length or SHA differs"));
        }
        Ok(Arc::new(SealedWitness {
            file: self.file,
            reservation: self.reservation,
            len: self.written,
            sha256: actual,
        }))
    }
}
pub struct SealedWitness {
    file: Arc<File>,
    reservation: Arc<Reservation>,
    len: u64,
    sha256: [u8; 32],
}
impl SealedWitness {
    pub fn len(&self) -> u64 {
        self.len
    }
    pub fn sha256(&self) -> [u8; 32] {
        self.sha256
    }
    pub fn reader(&self) -> Box<dyn Read + Send> {
        Box::new(WitnessRead {
            file: self.file.clone(),
            _reservation: self.reservation.clone(),
            position: 0,
            len: self.len,
        })
    }
}
struct WitnessRead {
    file: Arc<File>,
    _reservation: Arc<Reservation>,
    position: u64,
    len: u64,
}
impl Read for WitnessRead {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let width = output
            .len()
            .min(usize::try_from(self.len - self.position).unwrap_or(usize::MAX));
        if width == 0 {
            return Ok(0);
        }
        #[cfg(unix)]
        let read = {
            use std::os::unix::fs::FileExt;
            self.file.read_at(&mut output[..width], self.position)?
        };
        #[cfg(windows)]
        let read = {
            use std::os::windows::fs::FileExt;
            self.file.seek_read(&mut output[..width], self.position)?
        };
        if read == 0 {
            return Err(invalid("truncated sealed captured witness spool"));
        }
        self.position += read as u64;
        Ok(read)
    }
}
use meta_protocol::{
    index::pages::PathReadLimits,
    receipt::archive::index::{ReadNext, WitnessProofBuilder, WitnessProofSource},
    storage::CodecError,
};
fn codec(_: io::Error) -> CodecError {
    CodecError::Inconsistent
}
impl WitnessProofSource for SealedWitness {
    fn len(&self) -> u64 {
        self.len
    }
    fn sha256(&self) -> [u8; 32] {
        self.sha256
    }
    fn open_reader(&self) -> Result<Box<dyn Read + Send>, CodecError> {
        Ok(self.reader())
    }
}
/// One append-only original ancestor body. Each immutable prefix source has
/// its own tiny count header and a bounded positional reader, not a cloned
/// list of page bytes. The same proof quota stays charged until every
/// prefix reader closes. One canonical codec writes header/ancestor bytes.
type LocalProofCheck = Arc<dyn Fn() -> io::Result<()> + Send + Sync>;
struct PathSpool {
    body: WitnessSpool,
    root: [u8; 32],
    budget: PathReadLimits,
    pages: usize,
    total: u64,
    terminal: bool,
    check: LocalProofCheck,
}
struct PrefixWitness {
    header: Vec<u8>,
    file: Arc<File>,
    reservation: Arc<Reservation>,
    body_len: u64,
    sha256: [u8; 32],
    check: LocalProofCheck,
}
impl PrefixWitness {
    fn reader(&self) -> Box<dyn Read + Send> {
        Box::new(checked_proof_reader(
            std::io::Cursor::new(self.header.clone()).chain(WitnessRead {
                file: self.file.clone(),
                _reservation: self.reservation.clone(),
                position: 0,
                len: self.body_len,
            }),
            self.check.clone(),
        ))
    }
}
impl WitnessProofSource for PrefixWitness {
    fn len(&self) -> u64 {
        self.body_len + self.header.len() as u64
    }
    fn sha256(&self) -> [u8; 32] {
        self.sha256
    }
    fn open_reader(&self) -> Result<Box<dyn Read + Send>, CodecError> {
        Ok(self.reader())
    }
}
pub(super) fn checked_proof_reader(reader: impl Read, check: LocalProofCheck) -> impl Read {
    CheckedProofReader { reader, check }
}
struct CheckedProofReader<R> {
    reader: R,
    check: LocalProofCheck,
}
impl<R: Read> Read for CheckedProofReader<R> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        (self.check)()?;
        let n = self.reader.read(bytes)?;
        (self.check)()?;
        Ok(n)
    }
}
struct AppendBody<'a>(&'a mut WitnessSpool);
impl Write for AppendBody<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let width = bytes.len().min(WITNESS_CHUNK_BYTES);
        if width == 0 {
            return Ok(0);
        }
        self.0.append(self.0.written, &bytes[..width])?;
        Ok(width)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl WitnessSpoolPool {
    pub fn new_path(
        self: &Arc<Self>,
        scope: &[u8],
        root: [u8; 32],
        budget: PathReadLimits,
        signed_cap: u64,
        check: LocalProofCheck,
    ) -> Result<Box<dyn WitnessProofBuilder>, CodecError> {
        check().map_err(codec)?;
        let pages = u64::try_from(budget.max_page_reads).map_err(|_| CodecError::Bounds)?;
        let cap = signed_cap
            .min(self.maximum)
            .min(MAX_CANONICAL_WITNESS_BYTES);
        let overhead = 34u64
            .checked_add(pages.checked_mul(7).ok_or(CodecError::Bounds)?)
            .ok_or(CodecError::Bounds)?;
        let mut budget = budget;
        budget.max_total_bytes = budget
            .max_total_bytes
            .min(cap.checked_sub(overhead).ok_or(CodecError::Bounds)?);
        let bound =
            meta_protocol::receipt::archive::index::OriginalReadWitness::maximum_stream_bytes(
                budget,
            )?;
        let body = self.reserve(scope, bound, signed_cap).map_err(codec)?;
        Ok(Box::new(PathSpool {
            body,
            root,
            budget,
            pages: 0,
            total: 0,
            terminal: false,
            check,
        }))
    }
    /// Outbound original intent and future maximum legal path are reserved
    /// together BEFORE any original provider read. The immutable intent is
    /// the actual already-admitted canonical request, written in bounded
    /// chunks without any up-front large disk allocation.
    pub fn new_admission_path(
        self: &Arc<Self>,
        scope: &[u8],
        root: [u8; 32],
        budget: PathReadLimits,
        witness_cap: u64,
        intent: &[u8],
        intent_cap: u64,
        check: LocalProofCheck,
    ) -> Result<(Box<dyn WitnessProofBuilder>, Arc<SealedWitness>), CodecError> {
        check().map_err(codec)?;
        let bound =
            meta_protocol::receipt::archive::index::OriginalReadWitness::maximum_stream_bytes(
                budget,
            )?;
        let (mut body_intent, body) = self
            .reserve_admission(
                scope,
                u64::try_from(intent.len()).map_err(|_| CodecError::Bounds)?,
                bound,
                intent_cap,
                witness_cap,
            )
            .map_err(codec)?;
        for bytes in intent.chunks(WITNESS_CHUNK_BYTES) {
            check().map_err(codec)?;
            body_intent
                .append(body_intent.written, bytes)
                .map_err(codec)?;
        }
        let sealed = body_intent
            .finish(Sha256::digest(intent).into())
            .map_err(codec)?;
        Ok((
            Box::new(PathSpool {
                body,
                root,
                budget,
                pages: 0,
                total: 0,
                terminal: false,
                check,
            }),
            sealed,
        ))
    }
}
impl WitnessProofBuilder for PathSpool {
    fn append(&mut self, bytes: &[u8], next: ReadNext) -> Result<(), CodecError> {
        (self.check)().map_err(codec)?;
        let total = self
            .total
            .checked_add(bytes.len() as u64)
            .ok_or(CodecError::Bounds)?;
        if self.terminal
            || self.pages >= self.budget.max_page_reads
            || total > self.budget.max_total_bytes
        {
            return Err(CodecError::Bounds);
        }
        let terminal = matches!(next, ReadNext::Receipt);
        meta_protocol::receipt::archive::index::write_witness_ancestor(
            bytes,
            &next,
            &mut AppendBody(&mut self.body),
        )?;
        self.total = total;
        self.pages += 1;
        self.terminal = terminal;
        (self.check)().map_err(codec)?;
        Ok(())
    }
    fn source(&self) -> Result<Box<dyn WitnessProofSource>, CodecError> {
        let mut header = Vec::with_capacity(34);
        meta_protocol::receipt::archive::index::write_witness_header(
            self.root,
            self.pages,
            &mut header,
        )?;
        let mut prefix = PrefixWitness {
            header,
            file: self.body.file.clone(),
            reservation: self.body.reservation.clone(),
            body_len: self.body.written,
            sha256: [0; 32],
            check: self.check.clone(),
        };
        let mut reader = prefix.reader();
        let mut hash = Sha256::new();
        let mut chunk = [0u8; WITNESS_CHUNK_BYTES];
        loop {
            let n = reader.read(&mut chunk).map_err(codec)?;
            if n == 0 {
                break;
            }
            hash.update(&chunk[..n]);
        }
        prefix.sha256 = hash.finalize().into();
        Ok(Box::new(prefix))
    }
}
#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    pub(crate) fn test_dir(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("{name}-{}", std::process::id()));
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&path).unwrap();
        std::fs::canonicalize(&path).unwrap()
    }
    #[test]
    fn captured_witness_spool_exact_order_sha_quota_and_cleanup() {
        let path = test_dir("pangrova-witness-spool-test");
        let pool = WitnessSpoolPool::new(&path, 8, 16, 8).unwrap();
        let mut a = pool.reserve(b"a", 8, 8).unwrap();
        assert!(pool.reserve(b"a", 1, 8).is_err());
        let b = pool.reserve(b"b", 8, 8).unwrap();
        assert!(pool.reserve(b"c", 1, 8).is_err());
        assert!(a.append(1, b"x").is_err());
        a.append(0, b"1234").unwrap();
        a.append(4, b"5678").unwrap();
        assert!(std::fs::read_dir(&path).unwrap().next().is_none());
        let sealed = a.finish(Sha256::digest(b"12345678").into()).unwrap();
        let mut r = sealed.reader();
        let mut data = Vec::new();
        r.read_to_end(&mut data).unwrap();
        assert_eq!(data, b"12345678");
        drop(sealed);
        assert!(pool.reserve(b"a", 1, 8).is_err());
        drop(r);
        drop(b);
        let c = pool.reserve(b"a", 8, 8).unwrap();
        assert!(c.finish([0; 32]).is_err());
        assert!(pool.reserve(b"a", 8, 7).is_err());
        std::fs::remove_dir(&path).unwrap();
    }
    #[test]
    fn original_admission_two_sections_atomic_maximum_and_last_reader_cleanup() {
        let path = test_dir("pangrova-admission-spool-test");
        let intent_max = meta_protocol::receipt::admission::MAX_COLD_RECEIPT_INTENT_BYTES as u64;
        assert_eq!(MAX_CANONICAL_ADMISSION_SPOOL_BYTES, 273_712_937);
        let pool = WitnessSpoolPool::new(
            &path,
            MAX_CANONICAL_WITNESS_BYTES,
            MAX_CANONICAL_ADMISSION_SPOOL_BYTES,
            MAX_CANONICAL_ADMISSION_SPOOL_BYTES,
        )
        .unwrap();
        let (intent, witness) = pool
            .reserve_admission(
                b"a",
                intent_max,
                MAX_CANONICAL_WITNESS_BYTES,
                intent_max,
                MAX_CANONICAL_WITNESS_BYTES,
            )
            .unwrap();
        assert_eq!(intent.file.metadata().unwrap().len(), 0);
        assert_eq!(witness.file.metadata().unwrap().len(), 0);
        assert!(pool.reserve(b"a", 1, 1).is_err());
        assert!(pool.reserve(b"b", 1, 1).is_err());
        assert!(std::fs::read_dir(&path).unwrap().next().is_none());
        drop(intent);
        assert!(pool.reserve(b"a", 1, 1).is_err());
        drop(witness);
        assert!(pool
            .reserve_admission(b"a", intent_max + 1, 34, intent_max, 34)
            .is_err());
        assert!(pool
            .reserve_admission(b"a", 1, MAX_CANONICAL_WITNESS_BYTES + 1, 1, u64::MAX)
            .is_err());
        assert!(pool
            .reserve_admission(b"a", u64::MAX, 34, u64::MAX, 34)
            .is_err());
        let (mut intent, mut witness) = pool.reserve_admission(b"a", 4, 34, 4, 34).unwrap();
        assert!(intent.append(1, b"x").is_err());
        intent.append(0, b"body").unwrap();
        assert!(intent.append(4, b"x").is_err());
        assert!(witness.append(1, b"x").is_err());
        witness.append(0, &[7; 34]).unwrap();
        let intent = intent.finish(Sha256::digest(b"body").into()).unwrap();
        let witness = witness.finish(Sha256::digest([7; 34]).into()).unwrap();
        let mut read = intent.reader();
        let mut out = Vec::new();
        read.read_to_end(&mut out).unwrap();
        assert_eq!(out, b"body");
        drop(intent);
        drop(witness);
        assert!(pool
            .reserve_admission(
                b"a",
                intent_max,
                MAX_CANONICAL_WITNESS_BYTES,
                intent_max,
                MAX_CANONICAL_WITNESS_BYTES
            )
            .is_err());
        drop(read);
        assert!(pool
            .reserve_admission(
                b"a",
                intent_max,
                MAX_CANONICAL_WITNESS_BYTES,
                intent_max,
                MAX_CANONICAL_WITNESS_BYTES
            )
            .is_ok());
        let (mut intent, witness) = pool.reserve_admission(b"a", 4, 34, 4, 34).unwrap();
        intent.append(0, b"bo").unwrap();
        assert!(intent.finish(Sha256::digest(b"body").into()).is_err());
        drop(witness);
        assert!(std::fs::read_dir(&path).unwrap().next().is_none());
        std::fs::remove_dir(&path).unwrap();
    }
    #[test]
    fn captured_path_prefix_keeps_original_bytes_and_quota_without_copy() {
        use meta_protocol::receipt::archive::index::{OriginalReadWitness, ReadAncestor};
        let path = test_dir("pangrova-witness-path-test");
        let budget = PathReadLimits {
            max_page_reads: 3,
            max_total_bytes: 1024,
        };
        let pool = WitnessSpoolPool::new(&path, 2048, 4096, 2048).unwrap();
        let mut builder = pool
            .new_path(b"scope", [7; 32], budget, 2048, Arc::new(|| Ok(())))
            .unwrap();
        builder.append(b"first", ReadNext::Sibling(7)).unwrap();
        let first = builder.source().unwrap();
        builder.append(b"second", ReadNext::Receipt).unwrap();
        let second = builder.source().unwrap();
        assert!(builder.append(b"extra", ReadNext::Receipt).is_err());
        let mut reader = first.open_reader().unwrap();
        let mut raw = Vec::new();
        reader.read_to_end(&mut raw).unwrap();
        assert_eq!(
            OriginalReadWitness::decode(&raw, budget).unwrap(),
            OriginalReadWitness {
                root_commitment: [7; 32],
                ancestors: vec![ReadAncestor {
                    bytes: b"first".to_vec(),
                    next: ReadNext::Sibling(7)
                }]
            }
        );
        assert_eq!(first.sha256(), <[u8; 32]>::from(Sha256::digest(&raw)));
        let mut data = Vec::new();
        second
            .open_reader()
            .unwrap()
            .read_to_end(&mut data)
            .unwrap();
        assert_eq!(
            OriginalReadWitness::decode(&data, budget)
                .unwrap()
                .ancestors
                .len(),
            2
        );
        drop(builder);
        drop(first);
        drop(second);
        assert!(pool.reserve(b"scope", 2048, 2048).is_err());
        drop(reader);
        assert!(pool.reserve(b"scope", 2048, 2048).is_ok());
        assert!(std::fs::read_dir(&path).unwrap().next().is_none());
        std::fs::remove_dir(&path).unwrap();
    }

    #[test]
    fn expired_path_reader_stops_without_releasing_live_resource() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let path = test_dir("pangrova-witness-cancel-test");
        let pool = WitnessSpoolPool::new(&path, 128, 256, 128).unwrap();
        let live = Arc::new(AtomicBool::new(true));
        let flag = live.clone();
        let mut builder = pool
            .new_path(
                b"scope",
                [7; 32],
                PathReadLimits {
                    max_page_reads: 2,
                    max_total_bytes: 64,
                },
                128,
                Arc::new(move || {
                    if flag.load(Ordering::Acquire) {
                        Ok(())
                    } else {
                        Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "actual canceled fixture reader",
                        ))
                    }
                }),
            )
            .unwrap();
        builder.append(b"ancestor", ReadNext::Sibling(4)).unwrap();
        let source = builder.source().unwrap();
        let mut reader = source.open_reader().unwrap();
        let mut byte = [0];
        reader.read_exact(&mut byte).unwrap();
        drop(source);
        drop(builder);
        live.store(false, Ordering::Release);
        assert_eq!(
            reader.read_exact(&mut byte).unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        assert!(pool.reserve(b"scope", 128, 128).is_err());
        drop(reader);
        assert!(pool.reserve(b"scope", 128, 128).is_ok());
        std::fs::remove_dir(&path).unwrap();
    }
}
