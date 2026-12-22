//! Joined Native exact owner for the single modern SDK reader cohort.
//! Physical calls remain in the admitted host lease. The existing
//! JoinedReadTask owns every blocking completion, even if a wait is dropped.
//! This module constructs no provider or task retirement receipt.
use super::*;
use std::ffi::c_void;

pub(crate) type StatCall = unsafe extern "C" fn(*mut c_void, *mut LanceCObjectStat) -> i32;
pub(crate) type ReadCall = unsafe extern "C" fn(*mut c_void, u64, *mut u8, usize) -> i32;
pub(crate) type OwnerCall = unsafe extern "C" fn(*mut c_void);

pub(crate) use pangrova_native_filesystem::ffi::PangrovaFsObjectStat as LanceCObjectStat;

/// Exact layout of LanceCJoinedReadOwner in lance_c_ffi.h. The host receives
/// no SDK path or provider selection. The only operation that releases the
/// context is the close callback after every retained invocation joins.
#[repr(C)]
pub(crate) struct LanceCJoinedReadOwner {
    pub(crate) owner: *mut c_void,
    pub(crate) stat: Option<StatCall>,
    pub(crate) read: Option<ReadCall>,
    pub(crate) cancel: Option<OwnerCall>,
    pub(crate) close: Option<OwnerCall>,
}

impl LanceCJoinedReadOwner {
    /// A mutable ABI slot transfers its context exactly once. Empty slots
    /// tell the caller which contexts were consumed, including failed opens.
    pub(crate) fn take_slot(&mut self) -> Self {
        std::mem::replace(self, Self {
            owner: std::ptr::null_mut(),
            stat: None,
            read: None,
            cancel: None,
            close: None,
        })
    }
}

struct CallbackLease {
    owner: *mut c_void,
    stat: StatCall,
    read: ReadCall,
    cancel: OwnerCall,
    close: OwnerCall,
}

// Safety: the host supplies its one exact thread-safe lease; stat/read are
// synchronous and joined, cancellation may race, and no context is released
// while a retained Rust callback invocation still owns this Arc.
unsafe impl Send for CallbackLease {}
unsafe impl Sync for CallbackLease {}

impl Debug for CallbackLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeExactOwner")
    }
}

impl Drop for CallbackLease {
    fn drop(&mut self) {
        unsafe { (self.close)(self.owner) };
    }
}

impl CallbackLease {
    /// Transfer the already-admitted host context exactly once.
    unsafe fn take(table: LanceCJoinedReadOwner) -> object_store::Result<Self> {
        if !table.owner.is_null() {
            if let (Some(stat), Some(read), Some(cancel), Some(close)) =
                (table.stat, table.read, table.cancel, table.close)
            {
                return Ok(Self { owner: table.owner, stat, read, cancel, close });
            }
            if let Some(close) = table.close {
                unsafe { close(table.owner) };
            }
        }
        Err(denied("Incomplete Native exact callback owner"))
    }

    fn observed(&self) -> object_store::Result<JoinedObjectStat> {
        let mut actual = LanceCObjectStat::default();
        if unsafe { (self.stat)(self.owner, &mut actual) } != 0 {
            return Err(denied("Native exact HEAD failed"));
        }
        let version = actual.version.get(..actual.version_len as usize)
            .filter(|value| !value.is_empty())
            .and_then(|value| std::str::from_utf8(value).ok())
            .ok_or_else(|| denied("Native HEAD returned invalid version metadata"))?;
        let etag = actual.etag.get(..actual.etag_len as usize)
            .and_then(|value| std::str::from_utf8(value).ok())
            .ok_or_else(|| denied("Native HEAD returned invalid ETag metadata"))?;
        Ok(JoinedObjectStat {
            version: version.to_owned(),
            size: actual.size,
            last_modified_epoch_seconds: actual.last_modified_seconds,
            etag: (!etag.is_empty()).then(|| etag.to_owned()),
        })
    }

    fn read(&self, offset: u64, mut destination: Vec<u8>) -> object_store::Result<Vec<u8>> {
        if destination.is_empty() || destination.len() > JOINED_RANGE_BYTES
            || offset.checked_add(destination.len() as u64).is_none()
        {
            return Err(denied("Native callback range exceeds admitted buffer"));
        }
        if unsafe { (self.read)(self.owner, offset, destination.as_mut_ptr(), destination.len()) } != 0 {
            return Err(denied("Native exact range failed"));
        }
        // Return the same allocation. The host borrows its pointer only inside
        // the joined synchronous callback; no second payload copy.
        Ok(destination)
    }
}

#[derive(Debug)]
struct NativeCallbackOwner {
    task: Arc<JoinedReadTask>,
    lease: Arc<CallbackLease>,
}

impl NativeCallbackOwner {
    unsafe fn take(
        task: Arc<JoinedReadTask>,
        table: LanceCJoinedReadOwner,
    ) -> object_store::Result<Self> {
        Ok(Self { task, lease: Arc::new(unsafe { CallbackLease::take(table)? }) })
    }

    #[cfg(all(test, feature = "native-owner-fixtures"))]
    fn request_task_cancel(&self) {
        unsafe { (self.lease.cancel)(self.lease.owner) };
    }
}

/// Transfer one original accepted host object context and attach it to
/// the same existing task latch used by all its other selected objects.
///
/// Safety: the table must have been created by the admitted Native host;
/// ownership transfers exactly once and the callbacks obey the synchronous,
/// thread-safe borrowed-buffer and object-only release contract in the C
/// header. The expected path/version/size are the original catalog facts,
/// not observations produced by this table.
pub(crate) unsafe fn take_joined_source(
    task: Arc<JoinedReadTask>,
    table: LanceCJoinedReadOwner,
    path: Path,
    version: String,
    size: u64,
) -> object_store::Result<JoinedReadSource> {
    let owner = Arc::new(unsafe { NativeCallbackOwner::take(task.clone(), table)? });
    JoinedReadSource::new(task, owner, path, version, size)
}

#[cfg(feature = "official-candidate")]
pub(crate) async fn open_original_ordinary(joined: &Arc<JoinedReadTask>, original: &crate::table::managed_reference::OriginalOrdinaryObject,
        owner: &mut LanceCJoinedReadOwner) -> std::result::Result<crate::storage::exact_object::ExactObject, String> {
    let source = unsafe { take_joined_source(joined.clone(), owner.take_slot(), original.path.clone(),
        original.version.clone(), original.size) }.map_err(|error| error.to_string())?;
    crate::storage::exact_object::ExactObject::from_joined(source, JOINED_RANGE_BYTES).await.map_err(|error| error.to_string())
}

#[async_trait]
impl JoinedExactOwner for NativeCallbackOwner {
    async fn stat(&self) -> object_store::Result<JoinedObjectStat> {
        let lease = self.lease.clone();
        self.task.blocking_call(move || lease.observed()).await
    }

    async fn read_at(&self, offset: u64, destination: Vec<u8>) -> object_store::Result<Vec<u8>> {
        let lease = self.lease.clone();
        self.task.blocking_call(move || lease.read(offset, destination)).await
    }
}


#[cfg(test)]
mod normal_tests {
    use super::*;
    use crate::storage::exact_object::ExactObject;
    use futures::TryStreamExt;
    use std::sync::atomic::AtomicUsize;

    // Ordinary local callback owner. This covers the actual C ownership
    // adapter independently of the optional linked Native OSS fixture.
    struct LocalOwner {
        bytes: [u8; 4],
        closed: Arc<AtomicUsize>,
    }

    unsafe extern "C" fn stat(owner: *mut c_void, out: *mut LanceCObjectStat) -> i32 {
        let (Some(owner), Some(out)) = (
            (unsafe { owner.cast::<LocalOwner>().as_ref() }),
            (unsafe { out.as_mut() }),
        ) else {
            return -1;
        };
        let mut value = LanceCObjectStat::default();
        value.size = owner.bytes.len() as u64;
        value.last_modified_seconds = 1_700_000_000;
        let version = b"local-fixture-1";
        value.version[..version.len()].copy_from_slice(version);
        value.version_len = version.len() as u32;
        *out = value;
        0
    }

    unsafe extern "C" fn read(
        owner: *mut c_void, offset: u64, destination: *mut u8, count: usize,
    ) -> i32 {
        let Some(owner) = (unsafe { owner.cast::<LocalOwner>().as_ref() }) else {
            return -1;
        };
        let Ok(offset) = usize::try_from(offset) else { return -1; };
        let Some(end) = offset.checked_add(count) else { return -1; };
        let Some(bytes) = owner.bytes.get(offset..end) else { return -1; };
        if destination.is_null() {
            return -1;
        }
        // Borrow only the actual caller-owned destination for this joined call.
        unsafe { std::slice::from_raw_parts_mut(destination, count) }.copy_from_slice(bytes);
        0
    }

    unsafe extern "C" fn cancel(_: *mut c_void) {}

    unsafe extern "C" fn close(owner: *mut c_void) {
        if !owner.is_null() {
            let owner = unsafe { Box::from_raw(owner.cast::<LocalOwner>()) };
            owner.closed.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn actual_callback_table_reads_bounded_bytes_and_releases_one_owner() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2).enable_all().build().unwrap();
        runtime.block_on(async {
            // Match the existing C stat layout on the supported Native host.
            assert_eq!(std::mem::size_of::<LanceCObjectStat>(), 5144);
            assert_eq!(std::mem::offset_of!(LanceCObjectStat, version), 24);
            assert_eq!(std::mem::offset_of!(LanceCObjectStat, etag), 1048);
            let task = Arc::new(JoinedReadTask::default());
            let closed = Arc::new(AtomicUsize::new(0));
            let table = LanceCJoinedReadOwner {
                owner: Box::into_raw(Box::new(LocalOwner {
                    bytes: *b"lanc",
                    closed: closed.clone(),
                })).cast(),
                stat: Some(stat), read: Some(read), cancel: Some(cancel), close: Some(close),
            };
            let source = unsafe {
                take_joined_source(task.clone(), table, Path::from("accepted"),
                    "local-fixture-1".to_owned(), 4)
            }.unwrap();
            let object = ExactObject::from_joined(source, JOINED_RANGE_BYTES).await.unwrap();
            assert!(object.belongs_to_joined_task(&task));
            let mut stream = object.stream_range(0..4, 2).await.unwrap();
            assert_eq!(stream.try_next().await.unwrap().unwrap().as_ref(), b"la");
            assert_eq!(stream.try_next().await.unwrap().unwrap().as_ref(), b"nc");
            assert!(stream.try_next().await.unwrap().is_none());
            drop(stream);
            task.close().await.unwrap();
            assert_eq!(closed.load(Ordering::Relaxed), 0);
            drop(object);
            assert_eq!(closed.load(Ordering::Relaxed), 1);
        });
    }
}

#[cfg(all(test, feature = "native-owner-fixtures"))]
#[path = "../../sdk-tests/modern-catalog/src/joined_owner/native_callback/tests.rs"]
mod tests;
