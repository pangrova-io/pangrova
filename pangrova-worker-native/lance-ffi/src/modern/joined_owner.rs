//! Adapter boundary for a caller-owned exact storage object. The future Native
//! implementation must use the existing task/credential lease and return only
//! joined calls. This proof does not construct a provider or grant authority.
use std::{
    fmt::Debug,
    future::Future,
    ops::Range,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

use async_trait::async_trait;
use bytes::Bytes;
use futures::{stream, StreamExt};
use object_store::{path::Path, GetOptions, GetResult, GetResultPayload, ObjectMeta};
use tokio::{sync::{Mutex, oneshot}, task::JoinHandle};

pub(crate) const JOINED_RANGE_BYTES: usize = 8 * 1024 * 1024;

/// Complete a synchronous admitted metadata/read command on an operation-
/// owned runtime. Command-specific SDK/task owners must explicitly close
/// before successful output, and the runtime itself joins blocking work
/// before returning. Never detach an in-flight SDK future as completion.
#[cfg(feature = "official-candidate")]
pub(crate) fn complete_command<T>(
    deadline_epoch_ms: u64,
    operation: impl Future<Output = std::result::Result<T, String>>,
) -> std::result::Result<T, String> {
    crate::managed_reference::remaining_commit_time(deadline_epoch_ms)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all().build().map_err(|error| error.to_string())?;
    let result = runtime.block_on(operation);
    drop(runtime);
    crate::managed_reference::remaining_commit_time(deadline_epoch_ms)?;
    result
}


fn denied(message: &'static str) -> object_store::Error {
    object_store::Error::Generic {
        store: "joined exact object",
        source: std::io::Error::other(message).into(),
    }
}

/// Positive provider HEAD from the same exact object owner as the range call.
/// The caller's accepted key is not supplied or inferred by this observation.
#[derive(Debug)]
pub(crate) struct JoinedObjectStat {
    pub(crate) version: String,
    pub(crate) size: u64,
    pub(crate) last_modified_epoch_seconds: i64,
    pub(crate) etag: Option<String>,
}

/// No provider lookup, retry, independent lease, or background operation.
/// The selected owner verifies the original revision and full returned range;
/// a successful operation has joined before returning. A dropped future must
/// not detach the underlying owner's operation.
#[async_trait]
pub(crate) trait JoinedExactOwner: Debug + Send + Sync {
    async fn stat(&self) -> object_store::Result<JoinedObjectStat>;
    // Owned bounded destination crosses a blocking host callback without a
    // borrowed pointer escaping its lifetime. The host fills the same buffer.
    async fn read_at(&self, offset: u64, destination: Vec<u8>) -> object_store::Result<Vec<u8>>;
}

/// One SDK-side terminal latch for all selected objects of a task. The proof
/// conservatively serializes entered operations; Native still owns the actual
/// admission, credential/deadline budget and join. This latch only prevents
/// SDK retry loops from re-entering a failed or closed owner.
#[derive(Debug, Default)]
pub(crate) struct JoinedReadTask {
    terminal: AtomicBool,
    serial: Mutex<()>,
    // At most one entered blocking callback under the serial task admission.
    // If its async wait is dropped, this owner still joins the real call.
    pending: std::sync::Mutex<Vec<JoinHandle<()>>>,
}

struct PendingCall<'a> {
    terminal: &'a AtomicBool,
    completed: bool,
}
impl Drop for PendingCall<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.terminal.store(true, Ordering::Release);
        }
    }
}

impl JoinedReadTask {
    /// A cursor exporting cached schema/output is still part of this owner.
    /// A closed or failed task cannot continue merely because no callback is
    /// required to return the next already-decoded page.
    #[cfg(all(feature = "official-candidate", feature = "qualification"))]
    pub(crate) fn require_active(&self) -> object_store::Result<()> {
        if self.terminal.load(Ordering::Acquire) {
            return Err(denied("Exact read task is terminal"));
        }
        Ok(())
    }

    async fn call<T>(
        &self,
        operation: impl Future<Output = object_store::Result<T>> + Send,
    ) -> object_store::Result<T> {
        let _owner = self.serial.lock().await;
        if self.terminal.load(Ordering::Acquire) {
            return Err(denied("Exact read task is terminal"));
        }
        let mut pending = PendingCall {
            terminal: &self.terminal,
            completed: false,
        };
        let value = operation.await?;
        if self.terminal.load(Ordering::Acquire) {
            return Err(denied("Exact read task closed during the joined operation"));
        }
        pending.completed = true;
        Ok(value)
    }

    pub(crate) async fn close(&self) -> object_store::Result<()> {
        self.terminal.store(true, Ordering::Release);
        let _drained = self.serial.lock().await;
        self.drain_blocking().await?;
        Ok(())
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
        let handle = self.handle.as_mut()
            .ok_or_else(|| denied("Missing owned blocking completion"))?;
        let result = handle.await;
        self.handle.take();
        result.map_err(|_| denied("Native exact blocking call did not join"))
    }
}

impl JoinedReadTask {
    // Private to this owner. All callers enter through call(), which holds
    // serial admission until the completion or its PendingJoin is retained.
    pub(crate) async fn blocking_call<T: Send + 'static>(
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

    async fn drain_blocking(&self) -> object_store::Result<()> {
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


#[cfg(feature = "snapshot-reader")]
#[path = "native_owner.rs"]
pub(crate) mod native_owner;

/// One original selected object under the shared task latch, not a producer
/// or constructor for a catalog receipt. Only actual HEAD supplies ObjectMeta.
#[derive(Debug, Clone)]
pub(crate) struct JoinedReadSource {
    task: Arc<JoinedReadTask>,
    owner: Arc<dyn JoinedExactOwner>,
    path: Path,
    version: String,
    size: u64,
}

impl JoinedReadSource {
    pub(crate) fn new(
        task: Arc<JoinedReadTask>,
        owner: Arc<dyn JoinedExactOwner>,
        path: Path,
        version: String,
        size: u64,
    ) -> object_store::Result<Self> {
        if path.as_ref().is_empty()
            || version.is_empty()
            || version == "null"
            || version.len() > 1024
            || version.chars().any(|ch| ch.is_control() || ch == ' ')
        {
            return Err(denied("Joined object needs the original immutable revision"));
        }
        Ok(Self {
            task,
            owner,
            path,
            version,
            size,
        })
    }

    pub(crate) fn location(&self) -> &Path {
        &self.path
    }

    pub(crate) fn size(&self) -> u64 {
        self.size
    }

    /// Same caller-owned task lifetime; this does not compare a provider
    /// namespace or grant a new exact object revision.
    pub(crate) fn belongs_to(&self, task: &Arc<JoinedReadTask>) -> bool {
        Arc::ptr_eq(&self.task, task)
    }

    pub(crate) async fn observe(
        &self,
        previous: Option<&ObjectMeta>,
    ) -> object_store::Result<ObjectMeta> {
        self.task.call(async {
            let actual = self.owner.stat().await?;
            if actual.version != self.version || actual.size != self.size
                || actual.etag.as_ref().is_some_and(|etag| {
                    etag.is_empty() || etag.len() > 4096 || etag == "*"
                        || etag.chars().any(char::is_control)
                })
            {
                return Err(denied("Joined HEAD differs from the original exact object"));
            }
            let last_modified = chrono::DateTime::from_timestamp(actual.last_modified_epoch_seconds, 0)
                .ok_or_else(|| denied("Joined HEAD has no representable provider timestamp"))?;
            let meta = ObjectMeta {
                location: self.path.clone(),
                last_modified,
                size: actual.size,
                e_tag: actual.etag,
                version: Some(actual.version),
            };
            if let Some(previous) = previous {
                crate::control_metadata::ObservedRevision::new(previous)?
                    .require_metadata(&meta)?;
                if previous.last_modified != meta.last_modified || previous.e_tag != meta.e_tag {
                    return Err(denied("Immutable joined metadata changed"));
                }
            }
            Ok(meta)
        }).await
    }

    pub(crate) async fn head(
        &self,
        previous: &ObjectMeta,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if !options.head || options.range.is_some() || !options.extensions.is_empty()
            || options.version.as_ref().is_some_and(|version| version != &self.version)
        {
            return Err(denied("Joined HEAD cannot reinterpret range or extensions"));
        }
        let actual = self.observe(Some(previous)).await?;
        options.check_preconditions(&actual)?;
        let size = actual.size;
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::empty().boxed()),
            meta: actual,
            range: 0..size,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }

    pub(crate) async fn read(
        &self,
        observed: &ObjectMeta,
        range: Range<u64>,
        bound: usize,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if options.head
            || !options.extensions.is_empty()
            || options.version.as_ref().is_some_and(|version| version != &self.version)
            || observed.location != self.path
            || observed.size != self.size
            || observed.version.as_deref() != Some(self.version.as_str())
            || range.start >= range.end
            || range.end > self.size
        {
            return Err(denied("Invalid joined exact read range"));
        }
        let count = usize::try_from(range.end - range.start)
            .map_err(|_| denied("Joined exact range cannot fit in memory"))?;
        if count > bound || count > JOINED_RANGE_BYTES {
            return Err(denied("Joined exact range exceeds its admitted byte bound"));
        }
        options.check_preconditions(observed)?;
        let bytes = self.task.call(async {
            let mut destination = Vec::new();
            destination
                .try_reserve_exact(count)
                .map_err(|_| denied("Joined exact range allocation failed"))?;
            destination.resize(count, 0);
            let destination = self.owner.read_at(range.start, destination).await?;
            if destination.len() != count {
                return Err(denied("Joined owner returned a different buffer length"));
            }
            Ok(Bytes::from(destination))
        }).await?;
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(bytes) }).boxed()),
            meta: observed.clone(),
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }
}

#[cfg(test)]
#[path = "../../sdk-tests/modern-catalog/src/joined_owner/tests.rs"]
mod tests;
