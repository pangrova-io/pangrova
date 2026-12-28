//! Host-owned background tasks. Long-lived reapers and idle timers are spawned
//! into a shared `TaskGroup`; the host cancels and joins every task on shutdown.
//! A local-only group aborts its remaining tasks when its last owner drops.
use std::{
    future::Future,
    io,
    sync::{Arc, Mutex},
};
use tokio::{
    sync::watch,
    task::{JoinHandle, JoinSet},
    time::{timeout_at, Instant},
};

#[derive(Clone)]
pub struct TaskGroup {
    inner: Arc<Inner>,
}

struct Inner {
    stop: watch::Sender<bool>,
    tasks: Mutex<Vec<(&'static str, JoinHandle<()>)>>,
}

/// Cancellation view handed to a host-owned task.
#[derive(Clone)]
pub struct TaskCancellation {
    stop: watch::Receiver<bool>,
}

impl TaskCancellation {
    pub fn is_stopped(&self) -> bool {
        *self.stop.borrow()
    }
    /// Resolves once the owning host requests shutdown or drops the group.
    pub async fn stopped(&mut self) {
        if *self.stop.borrow() {
            return;
        }
        while self.stop.changed().await.is_ok() {
            if *self.stop.borrow() {
                return;
            }
        }
    }
}

impl TaskGroup {
    pub fn new() -> Self {
        let (stop, _) = watch::channel(false);
        Self {
            inner: Arc::new(Inner {
                stop,
                tasks: Mutex::new(Vec::new()),
            }),
        }
    }

    /// Spawn one host-owned task. The task must observe its cancellation view
    /// and finish any work it already owns before the host deadline.
    pub fn spawn<Fut>(
        &self,
        name: &'static str,
        make: impl FnOnce(TaskCancellation) -> Fut,
    ) -> io::Result<()>
    where
        Fut: Future<Output = ()> + Send + 'static,
    {
        if *self.inner.stop.borrow() {
            return Err(io::Error::other("host task group already stopped"));
        }
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|_| io::Error::other("host task runtime unavailable"))?;
        let cancellation = TaskCancellation {
            stop: self.inner.stop.subscribe(),
        };
        let task = make(cancellation);
        let mut tasks = self
            .inner
            .tasks
            .lock()
            .map_err(|_| io::Error::other("host task registry unavailable"))?;
        // Preparation cannot hold the registry lock. A concurrent drain may
        // have closed registration and taken the last handle in the meantime.
        if *self.inner.stop.borrow() {
            return Err(io::Error::other("host task group already stopped"));
        }
        let join = handle.spawn(task);
        tasks.push((name, join));
        Ok(())
    }

    /// Signal every task and await its termination before `end`.
    pub async fn shutdown(&self, end: Instant) -> io::Result<()> {
        // A completed or empty group may have no watch receivers. Keep the
        // closed state even then and never report another owner's drain as ours.
        if self.inner.stop.send_replace(true) {
            return Err(io::Error::other(
                "host task group shutdown already requested",
            ));
        }
        let handles = match self.inner.tasks.lock() {
            Ok(mut tasks) => std::mem::take(&mut *tasks),
            Err(_) => return Err(io::Error::other("host task registry unavailable")),
        };
        let mut tasks: JoinSet<(&'static str, Result<(), tokio::task::JoinError>)> = JoinSet::new();
        let mut aborts = Vec::with_capacity(handles.len());
        for (name, handle) in handles {
            aborts.push(handle.abort_handle());
            tasks.spawn(async move { (name, handle.await) });
        }
        let mut problem = None;
        while !tasks.is_empty() {
            match timeout_at(end, tasks.join_next()).await {
                Ok(Some(Ok((_, Ok(()))))) => {}
                Ok(Some(Ok((name, Err(_))))) => {
                    problem = Some(io::Error::other(format!(
                        "host background task {name} did not stop cleanly"
                    )));
                }
                Ok(Some(Err(_))) => {
                    problem = Some(io::Error::other("host background task join failed"));
                }
                Ok(None) => break,
                Err(_) => {
                    tasks.abort_all();
                    for abort in aborts {
                        abort.abort();
                    }
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "host background task shutdown deadline expired",
                    ));
                }
            }
        }
        problem.map_or(Ok(()), Err)
    }
}

impl Default for TaskGroup {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
        if let Ok(mut tasks) = self.tasks.lock() {
            for (_, handle) in tasks.drain(..) {
                handle.abort();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    use std::time::Duration;

    #[tokio::test]
    async fn second_shutdown_cannot_claim_an_unfinished_drain() {
        let group = TaskGroup::new();
        let (stopping, started) = tokio::sync::oneshot::channel();
        let (release, finished) = tokio::sync::oneshot::channel();
        group
            .spawn("drain", move |mut stop| async move {
                stop.stopped().await;
                stopping.send(()).unwrap();
                finished.await.unwrap();
            })
            .unwrap();
        let owner = group.clone();
        let end = Instant::now() + Duration::from_secs(2);
        let draining = tokio::spawn(async move { owner.shutdown(end).await });
        started.await.unwrap();
        assert!(group.shutdown(end).await.is_err());
        assert!(!draining.is_finished());
        release.send(()).unwrap();
        draining.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn empty_host_shutdown_permanently_closes_registration() {
        let group = TaskGroup::new();
        group
            .shutdown(Instant::now() + Duration::from_secs(2))
            .await
            .unwrap();
        assert!(group.spawn("late", |_| async {}).is_err());
    }

    #[tokio::test]
    async fn shutdown_during_task_preparation_cannot_lose_a_registration() {
        let group = TaskGroup::new();
        let pending = group.clone();
        let (entered, preparing) = tokio::sync::oneshot::channel();
        let (start, registered) = std::sync::mpsc::channel();
        let task = tokio::task::spawn_blocking(move || {
            pending.spawn("registering", move |mut stop| {
                entered.send(()).unwrap();
                registered.recv_timeout(Duration::from_secs(2)).unwrap();
                async move { stop.stopped().await }
            })
        });
        preparing.await.unwrap();
        let shutdown = group
            .shutdown(Instant::now() + Duration::from_secs(2))
            .await;
        start.send(()).unwrap();
        let result = task.await.unwrap();
        shutdown.unwrap();
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn host_shutdown_signals_and_joins_every_task() {
        let group = TaskGroup::new();
        let stopped = Arc::new(AtomicBool::new(false));
        let observed = stopped.clone();
        group
            .spawn("test_task", move |mut cancellation| async move {
                cancellation.stopped().await;
                observed.store(true, Ordering::SeqCst);
            })
            .unwrap();
        let end = Instant::now() + Duration::from_secs(2);
        group.shutdown(end).await.unwrap();
        assert!(stopped.load(Ordering::SeqCst));
        // A stopped group rejects new work.
        assert!(group.spawn("late", |_| async {}).is_err());
    }

    #[tokio::test]
    async fn drop_aborts_local_only_tasks_without_leaking() {
        struct Guard(Arc<AtomicBool>);
        impl Drop for Guard {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let group = TaskGroup::new();
        let dropped = Arc::new(AtomicBool::new(false));
        let guard = Guard(dropped.clone());
        group
            .spawn("looping", move |mut cancellation| async move {
                let _guard = guard;
                cancellation.stopped().await;
            })
            .unwrap();
        drop(group);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(dropped.load(Ordering::SeqCst));
    }
}
