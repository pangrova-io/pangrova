//! Test-graph bridge for the existing joined Native exact owner. Physical
//! calls stay in the C++ lease; the SDK-facing task owns every blocking
//! completion, including an entered operation whose Rust future was dropped.
use super::*;
use std::ffi::c_void;
use tokio::{sync::oneshot, task::JoinHandle};

type StatCall = unsafe extern "C" fn(*mut c_void, *mut NativeObjectStat) -> i32;
type ReadCall = unsafe extern "C" fn(*mut c_void, u64, *mut u8, usize) -> i32;
type OwnerCall = unsafe extern "C" fn(*mut c_void);

#[repr(C)]
struct NativeObjectStat {
    size: u64,
    last_modified_seconds: i64,
    version_len: u32,
    etag_len: u32,
    version: [u8; 1024],
    etag: [u8; 4096],
}

impl Default for NativeObjectStat {
    fn default() -> Self {
        Self {
            size: 0,
            last_modified_seconds: 0,
            version_len: 0,
            etag_len: 0,
            version: [0; 1024],
            etag: [0; 4096],
        }
    }
}

/// Fixture callback ABI mirrors the existing ABI15 stat layout. The host
/// context is retained once and never receives an SDK path or provider name.
#[repr(C)]
struct NativeOwnerCallbacks {
    owner: *mut c_void,
    stat: Option<StatCall>,
    read: Option<ReadCall>,
    cancel: Option<OwnerCall>,
    close: Option<OwnerCall>,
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
    unsafe fn take(table: NativeOwnerCallbacks) -> object_store::Result<Self> {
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
        let mut actual = NativeObjectStat::default();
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
        table: NativeOwnerCallbacks,
    ) -> object_store::Result<Self> {
        Ok(Self { task, lease: Arc::new(unsafe { CallbackLease::take(table)? }) })
    }

    fn cancel(&self) {
        unsafe { (self.lease.cancel)(self.lease.owner) };
    }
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

// A dropped async wait transfers the handle into the same task. The closure
// also retains that task/context, so no active host allocation can be freed
// even if a caller abandons the async future. Explicit close joins every
// retained handle before reporting a drained SDK owner.
struct PendingJoin<'a> {
    task: &'a JoinedReadTask,
    handle: Option<JoinHandle<()>>,
}

impl Drop for PendingJoin<'_> {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            self.task.pending.lock().unwrap_or_else(|error| error.into_inner()).push(handle);
        }
    }
}

impl PendingJoin<'_> {
    async fn join(&mut self) -> object_store::Result<()> {
        let result = self.handle.as_mut().expect("owned blocking completion").await;
        self.handle.take();
        result.map_err(|_| denied("Native exact blocking call did not join"))
    }
}

impl JoinedReadTask {
    async fn blocking_call<T: Send + 'static>(
        self: &Arc<Self>,
        call: impl FnOnce() -> object_store::Result<T> + Send + 'static,
    ) -> object_store::Result<T> {
        if self.terminal.load(Ordering::Acquire)
            || !self.pending.lock().unwrap_or_else(|error| error.into_inner()).is_empty()
        {
            return Err(denied("Native exact callback task is terminal"));
        }
        let task = self.clone();
        let (send, receive) = oneshot::channel();
        let handle = tokio::task::spawn_blocking(move || {
            // This thread is outside the async SDK worker; a host backend can
            // synchronously use its existing runtime without nested block_on.
            let result = if task.terminal.load(Ordering::Acquire) {
                Err(denied("Native exact callback closed before entry"))
            } else {
                call()
            };
            let _ = send.send(result);
        });
        let mut joined = PendingJoin { task: self, handle: Some(handle) };
        let result = receive.await;
        joined.join().await?;
        result.map_err(|_| denied("Native exact callback returned no result"))?
    }

    pub(super) async fn drain_blocking(&self) -> object_store::Result<()> {
        let mut failure = None;
        loop {
            // Pop one handle only; cancellation while joining returns that
            // handle to this same task, never drops unjoined work.
            let next = self.pending.lock().unwrap_or_else(|error| error.into_inner()).pop();
            let Some(handle) = next else { break };
            let mut joined = PendingJoin { task: self, handle: Some(handle) };
            if let Err(error) = joined.join().await {
                failure = Some(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

#[cfg(test)]
mod tests;
