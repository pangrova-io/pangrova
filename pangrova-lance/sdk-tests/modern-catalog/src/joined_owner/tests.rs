use super::*;
use crate::{
    table::control_metadata::{observe, read_exact_range_observed, tests::{
        historical_s3_fixture, HistoricalS3Get,
    }},
    storage::exact_object::{ExactObject, ExactReadOnlyStore, MetadataReadBudget},
    storage::sdk::scoped_lance_store,
};
use object_store::aws::AmazonS3;
use std::sync::atomic::AtomicUsize;

// True official SDK transport for the ordinary synthetic fixture; not a
// second product provider or proof of a Native callback/lease implementation.
#[derive(Debug)]
struct SdkOwner {
    store: AmazonS3,
    observed: Mutex<Option<ObjectMeta>>,
    heads: AtomicUsize,
    reads: AtomicUsize,
}

#[async_trait]
impl JoinedExactOwner for SdkOwner {
    async fn stat(&self) -> object_store::Result<JoinedObjectStat> {
        self.heads.fetch_add(1, Ordering::Relaxed);
        let actual = observe(&self.store, &Path::from("accepted"), Some("historical-7")).await?;
        let stat = JoinedObjectStat {
            version: actual.version.clone().expect("actual historical fixture version"),
            size: actual.size,
            last_modified_epoch_seconds: actual.last_modified.timestamp(),
            etag: actual.e_tag.clone(),
        };
        *self.observed.lock().await = Some(actual);
        Ok(stat)
    }

    async fn read_at(&self, offset: u64, mut destination: Vec<u8>) -> object_store::Result<Vec<u8>> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let actual = self.observed.lock().await.clone()
            .ok_or_else(|| denied("Fixture owner has no actual HEAD"))?;
        let end = offset.checked_add(destination.len() as u64)
            .ok_or_else(|| denied("Fixture range overflow"))?;
        let result = read_exact_range_observed(
            &self.store, &actual, offset..end, destination.len(), GetOptions::default(),
        ).await?;
        let mut read = 0;
        let mut chunks = result.into_stream();
        while let Some(chunk) = chunks.next().await {
            let chunk = chunk?;
            destination[read..read + chunk.len()].copy_from_slice(&chunk);
            read += chunk.len();
        }
        if read != destination.len() {
            return Err(denied("Fixture joined range ended before its exact length"));
        }
        Ok(destination)
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn owner(store: AmazonS3) -> Arc<SdkOwner> {
    Arc::new(SdkOwner {
        store,
        observed: Mutex::new(None),
        heads: AtomicUsize::new(0),
        reads: AtomicUsize::new(0),
    })
}

async fn object(task: Arc<JoinedReadTask>, owner: Arc<SdkOwner>, size: u64) -> ExactObject {
    let source = JoinedReadSource::new(
        task, owner, Path::from("accepted"), "historical-7".to_owned(), size,
    ).unwrap();
    ExactObject::from_joined(source, JOINED_RANGE_BYTES).await.unwrap()
}

#[test]
fn actual_joined_historical_metadata_and_range_feed_official_reader() {
    historical_s3_fixture(3, 4, Some(HistoricalS3Get::Exact), |store| {
        runtime().block_on(async {
            let task = Arc::new(JoinedReadTask::default());
            let owner = owner(store);
            let object = object(task.clone(), owner.clone(), 4).await;
            let actual = object.verify().await.unwrap();
            assert_eq!(actual.location, Path::from("accepted"));
            assert_eq!(actual.version.as_deref(), Some("historical-7"));
            assert_eq!(actual.e_tag.as_deref(), Some("\"etag-seven\""));
            assert_eq!(actual.size, 4);
            assert_eq!(actual.last_modified, chrono::DateTime::parse_from_rfc2822(
                "Sun, 27 Oct 2024 12:00:00 GMT",
            ).unwrap());
            let budget = MetadataReadBudget::new(64);
            let sdk = scoped_lance_store(Arc::new(ExactReadOnlyStore::with_budget(
                object.clone(), budget.clone(),
            )));
            let reader = sdk.open(object.location()).await.unwrap();
            assert_eq!(reader.size().await.unwrap(), 4);
            assert_eq!(reader.get_range(0..4).await.unwrap().as_ref(), b"meta");
            assert_eq!(budget.remaining(), 60);
            assert_eq!(sdk.io_stats_snapshot().read_bytes, 4);
            assert_eq!(owner.heads.load(Ordering::Relaxed), 3);
            assert_eq!(owner.reads.load(Ordering::Relaxed), 1);
            task.close().await.unwrap();
            assert!(object.verify().await.is_err());
            assert_eq!(owner.heads.load(Ordering::Relaxed), 3);
        });
    });
}

#[test]
fn actual_joined_empty_object_uses_only_positive_exact_head() {
    historical_s3_fixture(2, 0, None, |store| {
        runtime().block_on(async {
            let task = Arc::new(JoinedReadTask::default());
            let owner = owner(store);
            let object = object(task.clone(), owner.clone(), 0).await;
            let mut range = object.stream_range(0..0, 4).await.unwrap();
            assert!(range.next().await.is_none());
            assert_eq!(owner.heads.load(Ordering::Relaxed), 2);
            assert_eq!(owner.reads.load(Ordering::Relaxed), 0);
            task.close().await.unwrap();
        });
    });
}

#[test]
fn actual_joined_provider_failure_is_terminal_across_sdk_retries_and_objects() {
    historical_s3_fixture(2, 4, Some(HistoricalS3Get::ServiceUnavailable), |store| {
        runtime().block_on(async {
            let task = Arc::new(JoinedReadTask::default());
            let owner = owner(store);
            let first = object(task.clone(), owner.clone(), 4).await;
            let second = object(task.clone(), owner.clone(), 4).await;
            let sdk = scoped_lance_store(Arc::new(ExactReadOnlyStore::with_budget(
                first.clone(), MetadataReadBudget::new(64),
            )));
            let reader = sdk.open(first.location()).await.unwrap();
            assert!(reader.get_range(0..4).await.is_err());
            assert_eq!(owner.reads.load(Ordering::Relaxed), 1);
            assert!(second.verify().await.is_err());
            assert_eq!(owner.heads.load(Ordering::Relaxed), 2);
            assert!(reader.get_range(0..4).await.is_err());
            assert_eq!(owner.reads.load(Ordering::Relaxed), 1);
            task.close().await.unwrap();
        });
    });
}

#[test]
fn task_close_drains_entered_operation_and_dropped_call_latches_admission() {
    use tokio::sync::Notify;

    runtime().block_on(async {
        let task = Arc::new(JoinedReadTask::default());
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let active = tokio::spawn({
            let task = task.clone();
            let started = started.clone();
            let release = release.clone();
            async move {
                task.call(async {
                    started.notify_one();
                    release.notified().await;
                    Ok(())
                }).await
            }
        });
        started.notified().await;
        let closing = tokio::spawn({
            let task = task.clone();
            async move { task.close().await.unwrap() }
        });
        while !task.terminal.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
        assert!(!closing.is_finished());
        release.notify_one();
        assert!(active.await.unwrap().is_err());
        closing.await.unwrap();
        assert!(task.call(async { Ok(()) }).await.is_err());

        let task = JoinedReadTask::default();
        let started = Notify::new();
        let mut entered = Box::pin(task.call(async {
            started.notify_one();
            std::future::pending::<object_store::Result<()>>().await
        }));
        tokio::select! {
            _ = started.notified() => {},
            _ = &mut entered => panic!("The test operation must remain entered"),
        }
        drop(entered);
        assert!(task.call(async { Ok(()) }).await.is_err());
        task.close().await.unwrap();
    });
}

/// Normal cancellation of an async caller must not detach its already
/// entered synchronous storage owner. No C++ callback or provider is mocked
/// as drained here; the real blocking completion must return before close.
#[test]
fn ordinary_joined_blocking_call_is_retained_until_actual_completion() {
    runtime().block_on(async {
        let task = Arc::new(JoinedReadTask::default());
        let (entered, observed) = oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let completed = Arc::new(AtomicBool::new(false));
        let active = tokio::spawn({
            let task = task.clone();
            let completed = completed.clone();
            async move {
                task.call(async {
                    task.blocking_call(move || {
                        entered.send(()).map_err(|_| denied("Ordinary call observer closed"))?;
                        wait.recv_timeout(std::time::Duration::from_secs(5))
                            .map_err(|_| denied("Ordinary call release timed out"))?;
                        completed.store(true, Ordering::Release);
                        Ok(())
                    })
                    .await
                })
                .await
            }
        });
        observed.await.unwrap();
        // The caller ends its wait, but the owner has not finished the actual
        // blocking operation yet. Task close must wait for that actual join.
        active.abort();
        assert!(active.await.unwrap_err().is_cancelled());
        let mut closing = tokio::spawn({
            let task = task.clone();
            async move { task.close().await }
        });
        tokio::select! {
            result = &mut closing => panic!("Closed before joined operation: {result:?}"),
            _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
        }
        assert!(!completed.load(Ordering::Acquire));
        release.send(()).unwrap();
        closing.await.unwrap().unwrap();
        assert!(completed.load(Ordering::Acquire));
        assert!(task.pending.lock().unwrap().is_empty());
    });
}

/// A successful private SDK command owns its runtime as well as the exact
/// read cohort. Normal runtime-owned blocking work must finish even when the
/// caller has already computed the result and closed its selected read task.
#[cfg(feature = "official-candidate")]
#[test]
fn ordinary_completed_command_joins_runtime_before_returning() {
    use std::{sync::mpsc, thread, time::{Duration, SystemTime, UNIX_EPOCH}};

    let deadline = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)
        .unwrap().as_millis()).unwrap() + 30_000;
    let (release, wait) = mpsc::channel();
    let (computed, observed) = mpsc::channel();
    let (completed, result) = mpsc::channel();
    let bytes_processed = Arc::new(AtomicUsize::new(0));
    let worker = thread::spawn({
        let bytes_processed = bytes_processed.clone();
        move || {
            let output = complete_command(deadline, async {
                let task = JoinedReadTask::default();
                let (entered, started) = oneshot::channel();
                let processing = tokio::task::spawn_blocking(move || {
                    entered.send(()).expect("ordinary blocking work started");
                    wait.recv_timeout(Duration::from_secs(10)).expect("ordinary work may finish");
                    let bytes = [17usize, 31, 89, 131];
                    bytes_processed.store(bytes.iter().sum(), Ordering::Release);
                });
                started.await.map_err(|error| error.to_string())?;
                task.close().await.map_err(|error| error.to_string())?;
                // The read task has joined, but an admitted runtime job still
                // owns its normal work. Completion must wait for that owner.
                drop(processing);
                computed.send(()).map_err(|error| error.to_string())?;
                Ok::<_, String>(4usize)
            });
            completed.send(output).expect("ordinary command result observed");
        }
    });
    observed.recv_timeout(Duration::from_secs(10)).unwrap();
    let first = result.recv_timeout(Duration::from_millis(100));
    release.send(()).unwrap();
    let (returned_early, output) = match first {
        Ok(value) => (true, value),
        Err(mpsc::RecvTimeoutError::Timeout) => {
            (false, result.recv_timeout(Duration::from_secs(10)).unwrap())
        }
        Err(error) => panic!("ordinary command disappeared: {error}"),
    };
    worker.join().unwrap();
    assert!(!returned_early, "ordinary command returned before its runtime joined");
    assert_eq!(output.unwrap(), 4);
    assert_eq!(bytes_processed.load(Ordering::Acquire), 268);
}
