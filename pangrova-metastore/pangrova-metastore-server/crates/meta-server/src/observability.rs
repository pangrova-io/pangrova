//! Bounded, secret-free structured JSON lifecycle events on stderr.
use meta_raft::node::RunningGroup;
use meta_service::transport::listener::ListenerMetrics;
use openraft::{async_runtime::WatchReceiver, metrics::SerdeInstant};
use serde_json::{json, Value};
use std::{
    io::{self, Write},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{self, SyncSender},
        Arc, OnceLock, Weak,
    },
    time::Duration,
};

// Never hold the signal loop or a Raft worker on a full supervisor pipe.
// Keep at most one metrics sample outstanding so a burst cannot fill the
// queue ahead of the ordered lifecycle events.
enum Output {
    Event(String),
    Sample(String),
    Flush(mpsc::Sender<()>),
}

struct Diagnostics {
    sender: SyncSender<Output>,
    sampling: Arc<AtomicBool>,
    dropped: AtomicU64,
    coalesced: AtomicU64,
}

static DIAGNOSTICS: OnceLock<Diagnostics> = OnceLock::new();

impl Diagnostics {
    fn queue(capacity: usize) -> (Self, mpsc::Receiver<Output>) {
        let (sender, receiver) = mpsc::sync_channel(capacity);
        let output = Self {
            sender,
            sampling: Arc::default(),
            dropped: AtomicU64::new(0),
            coalesced: AtomicU64::new(0),
        };
        (output, receiver)
    }

    fn enqueue(&self, record: Output) -> bool {
        if self.sender.try_send(record).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        true
    }

    fn counters(&self) -> Value {
        json!({
            "queue_dropped_total": self.dropped.load(Ordering::Relaxed),
            "coalesced_samples_total": self.coalesced.load(Ordering::Relaxed),
        })
    }

    fn report_held(&self, operation: &str, error: &io::Error, previous: &mut Option<&'static str>) {
        let class = error_class(error);
        if *previous != Some(class) {
            // Each task already checks for progress on its own schedule.
            // A full queue must not silence every later tick of this failure.
            *previous = self
                .enqueue(Output::Event(format!("{operation} held: {class}")))
                .then_some(class);
        }
    }

    fn start(mut writer: impl Write + Send + 'static) -> io::Result<Self> {
        let (output, receiver) = Self::queue(16);
        let pending = output.sampling.clone();
        std::thread::Builder::new()
            .name("meta-diagnostics".into())
            .spawn(move || {
                for item in receiver {
                    match item {
                        Output::Event(line) => {
                            let _ = writeln!(writer, "{line}");
                        }
                        Output::Sample(line) => {
                            let _ = writeln!(writer, "{line}");
                            pending.store(false, Ordering::Release);
                        }
                        Output::Flush(done) => {
                            let _ = writer.flush();
                            let _ = done.send(());
                        }
                    }
                }
            })?;
        Ok(output)
    }

    fn sample(&self, record: impl FnOnce() -> Value) {
        if self.sampling.swap(true, Ordering::AcqRel) {
            self.coalesced.fetch_add(1, Ordering::Relaxed);
        } else if !self.enqueue(Output::Sample(record().to_string())) {
            self.sampling.store(false, Ordering::Release);
        }
    }

    fn flush(&self, limit: Duration) -> bool {
        let (done, finished) = mpsc::channel();
        self.sender.try_send(Output::Flush(done)).is_ok() && finished.recv_timeout(limit).is_ok()
    }
}

pub fn start_diagnostics() -> io::Result<()> {
    DIAGNOSTICS
        .set(Diagnostics::start(io::stderr())?)
        .map_err(|_| io::Error::other("diagnostics already installed"))?;
    meta_raft::state_machine::install_read_diagnostics(read_failure)
}

fn read_failure(report: meta_raft::state_machine::ReadDiagnostic) {
    diagnostic(
        json!({
            "component": "meta-server",
            "event": "read_index_failure",
            "pid": std::process::id(),
            "stage": report.stage,
            "node_id": report.node_id,
            "term": report.term,
            "leader": report.leader,
            "quorum_ack_age_ms": report.quorum_ack_age_ms,
            "committed": report.committed,
            "applied": report.applied,
            "barrier": report.barrier,
            "selected": report.selected,
        })
        .to_string(),
    );
}

/// Diagnostic delivery is best effort. It never establishes readiness or
/// changes the durable result of a command.
pub fn diagnostic(line: String) {
    if let Some(output) = DIAGNOSTICS.get() {
        output.enqueue(Output::Event(line));
    }
}

pub(crate) fn report_held(operation: &str, error: &io::Error, previous: &mut Option<&'static str>) {
    if let Some(output) = DIAGNOSTICS.get() {
        output.report_held(operation, error, previous);
    }
}

pub fn flush_diagnostics() {
    if let Some(output) = DIAGNOSTICS.get() {
        output.flush(Duration::from_millis(250));
    }
}

fn public_group(group: &str) -> Option<&str> {
    crate::config::input::hex(group).ok().map(|_| group)
}

pub fn emit(
    event: &str,
    mode: &str,
    group_hex: &str,
    result: &str,
    error_class: Option<&str>,
    applied_index: Option<u64>,
) {
    let mut record = serde_json::json!({
        "event": event,
        "component": "meta-server",
        "version": env!("CARGO_PKG_VERSION"),
        "mode": mode,
        "group_id_hex": public_group(group_hex),
        "result": result,
    });
    if let Some(class) = error_class {
        record["error_class"] = serde_json::json!(class);
    }
    if let Some(index) = applied_index {
        record["applied_index"] = serde_json::json!(index);
    }
    diagnostic(record.to_string());
}

fn counters(items: impl Iterator<Item = (&'static str, u64)>) -> Value {
    Value::Object(
        items
            .map(|(key, count)| (key.into(), Value::from(count)))
            .collect(),
    )
}

fn age_ms<I: openraft::Instant>(stamp: SerdeInstant<I>) -> Option<u64> {
    u64::try_from(stamp.elapsed().as_millis()).ok()
}

/// SIGUSR1 is a local diagnostic, independent of readiness. Keep output size
/// constant even on hosts with many groups. Never hold a metrics borrow or
/// a physical group owner across the stderr write.
pub(crate) fn report_metrics(
    mode: &str,
    group_hex: &str,
    peer: &ListenerMetrics,
    user: &ListenerMetrics,
    groups: &[Weak<RunningGroup>],
) {
    let Some(output) = DIAGNOSTICS.get() else {
        return;
    };
    output.sample(|| {
        let selected = crate::config::input::hex(group_hex).ok();
        let mut live = 0usize;
        let mut leaders = 0usize;
        let mut without_leader = 0usize;
        let mut progress = Value::Null;
        for group in groups.iter().filter_map(Weak::upgrade) {
            let receiver = group.metrics();
            let metrics = receiver.borrow_watched();
            live += usize::from(metrics.running_state.is_ok());
            leaders += usize::from(metrics.state.is_leader());
            without_leader += usize::from(metrics.current_leader.is_none());
            if selected.as_ref() == Some(&group.placement().group_id) {
                progress = json!({
                    "node_id": metrics.id,
                    "running": metrics.running_state.is_ok(),
                    "state": format!("{:?}", metrics.state),
                    "term": metrics.current_term,
                    "leader": metrics.current_leader,
                    "quorum_ack_age_ms": metrics.last_quorum_acked.and_then(age_ms),
                    "leader_contact_age_ms": metrics.last_leader_contact.and_then(age_ms),
                    "last_log": metrics.last_log_index,
                    "local_committed": metrics.local_committed.as_ref().map(|id| id.index),
                    "cluster_committed": metrics.cluster_committed.as_ref().map(|id| id.index),
                    "applied": metrics.last_applied.as_ref().map(|id| id.index),
                    "snapshot": metrics.snapshot.as_ref().map(|id| id.index),
                    "purged": metrics.purged.as_ref().map(|id| id.index),
                });
                drop(metrics);
                progress["activity"] = counters(group.activity_counters());
            }
        }
        json!({
            "event": "host_metrics",
            "component": "meta-server",
            "version": env!("CARGO_PKG_VERSION"),
            "pid": std::process::id(),
            "mode": mode,
            "group_id_hex": public_group(group_hex),
            "group": progress,
            "groups": {
                "configured": groups.len(),
                "running": live,
                "leaders": leaders,
                "without_leader": without_leader,
            },
            "peer": counters(peer.counters()),
            "user": counters(user.counters()),
            "diagnostics": output.counters(),
        })
    });
}

pub fn error_class(error: &io::Error) -> &'static str {
    match error.kind() {
        io::ErrorKind::InvalidInput | io::ErrorKind::InvalidData => "invalid_input",
        io::ErrorKind::PermissionDenied => "permission_denied",
        io::ErrorKind::TimedOut => "deadline_exceeded",
        io::ErrorKind::WouldBlock => "unavailable",
        io::ErrorKind::AddrInUse | io::ErrorKind::AddrNotAvailable => "network_bind",
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => "capacity_exhausted",
        _ => storage_os_error_class(error),
    }
}

/// RocksDB and typed storage owners report OS allocation/denial failures as
/// generic `io::Error::other` messages. Keep their real operator-visible
/// classification instead of collapsing genuine ENOSPC/quota/read-only
/// conditions into `runtime_error`.
fn storage_os_error_class(error: &io::Error) -> &'static str {
    let message = error.to_string();
    if message.contains("No space left on device")
        || message.contains("Disk quota exceeded")
        || message.contains("Quota exceeded")
        || message.contains("File too large")
        || message.contains("Disk is full")
        || message.contains("disk is full")
        || message.contains("snapshot artifact quota exhausted")
        || message.contains("capacity exhausted")
    {
        return "capacity_exhausted";
    }
    if message.contains("Read-only file system")
        || message.contains("Permission denied")
        || message.contains("Operation not permitted")
    {
        return "permission_denied";
    }
    "runtime_error"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_group_arguments_are_never_echoed() {
        assert_eq!(public_group("726f6f74"), Some("726f6f74"));
        for invalid in ["/private/file", "invalid", "01\n", "", &"a".repeat(258)] {
            assert_eq!(public_group(invalid), None);
        }
    }

    #[test]
    fn full_queue_does_not_silence_an_ongoing_hold() {
        let (output, receiver) = Diagnostics::queue(1);
        let held = io::Error::new(io::ErrorKind::PermissionDenied, "private detail");
        let mut previous = None;
        assert!(output.enqueue(Output::Event("earlier event".into())));
        output.report_held("root maintenance", &held, &mut previous);
        assert_eq!(previous, None);
        assert!(matches!(receiver.try_recv(), Ok(Output::Event(line)) if line == "earlier event"));

        output.report_held("root maintenance", &held, &mut previous);
        assert!(matches!(receiver.try_recv(), Ok(Output::Event(line))
            if line == "root maintenance held: permission_denied"));
        output.report_held("root maintenance", &held, &mut previous);
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));

        // A different class ends the first streak even if its notification
        // cannot be queued. The original class can then be reported anew.
        assert!(output.enqueue(Output::Event("later event".into())));
        output.report_held(
            "root maintenance",
            &io::ErrorKind::StorageFull.into(),
            &mut previous,
        );
        assert_eq!(previous, None);
        assert!(matches!(receiver.try_recv(), Ok(Output::Event(line)) if line == "later event"));
        output.report_held("root maintenance", &held, &mut previous);
        assert!(matches!(receiver.try_recv(), Ok(Output::Event(line))
            if line == "root maintenance held: permission_denied"));
        assert_eq!(output.counters()["queue_dropped_total"], 2);
    }

    #[test]
    fn sample_rejection_releases_slot_and_coalescing_is_counted_separately() {
        let (output, receiver) = Diagnostics::queue(1);
        assert!(output.enqueue(Output::Event("occupied".into())));
        output.sample(|| output.counters());
        assert!(matches!(receiver.try_recv(), Ok(Output::Event(_))));
        output.sample(|| output.counters());
        output.sample(|| panic!("must not construct a duplicate sample"));
        let Ok(Output::Sample(sample)) = receiver.try_recv() else {
            panic!("sample slot did not reopen after queue rejection");
        };
        let sample: Value = serde_json::from_str(&sample).unwrap();
        assert_eq!(sample["queue_dropped_total"], 1);
        assert_eq!(sample["coalesced_samples_total"], 0);
        assert_eq!(output.counters()["queue_dropped_total"], 1);
        assert_eq!(output.counters()["coalesced_samples_total"], 1);
    }

    #[test]
    fn slow_diagnostic_reader_cannot_hold_the_shutdown_owner() {
        use std::io::Read;
        use std::os::unix::net::UnixStream;
        let (writer, mut reader) = UnixStream::pair().unwrap();
        let output = Diagnostics::start(writer).unwrap();
        output.sample(|| json!({"field": "z".repeat(4 * 1024 * 1024)}));
        output.sample(|| panic!("queued another sample while the first was outstanding"));
        assert!(!output.flush(Duration::from_millis(30)));
        assert_eq!(output.counters()["coalesced_samples_total"], 1);
        assert_eq!(output.counters()["queue_dropped_total"], 0);
        output
            .sender
            .try_send(Output::Event("shutdown_complete".into()))
            .unwrap();
        let drain = std::thread::spawn(move || {
            let mut bytes = Vec::new();
            reader.read_to_end(&mut bytes).unwrap();
            bytes
        });
        assert!(output.flush(Duration::from_secs(5)));
        drop(output);
        assert!(drain.join().unwrap().ends_with(b"shutdown_complete\n"));
    }

    #[test]
    fn error_classes_map_canonical_io_and_rocksdb_storage_failures_without_secrets() {
        assert_eq!(
            error_class(&io::Error::new(io::ErrorKind::InvalidInput, "bad")),
            "invalid_input"
        );
        assert_eq!(
            error_class(&io::Error::new(io::ErrorKind::PermissionDenied, "denied")),
            "permission_denied"
        );
        assert_eq!(
            error_class(&io::Error::new(io::ErrorKind::TimedOut, "timeout")),
            "deadline_exceeded"
        );
        assert_eq!(
            error_class(&io::Error::new(io::ErrorKind::StorageFull, "full")),
            "capacity_exhausted"
        );
        assert_eq!(
            error_class(&io::Error::new(io::ErrorKind::QuotaExceeded, "quota")),
            "capacity_exhausted"
        );
        assert_eq!(error_class(&io::Error::other("other")), "runtime_error");
        // Exact production error shape observed from real bounded-filesystem
        // fresh-root startup and RocksDB WAL append failures.
        let enospc = io::Error::other(
            "RocksDB I/O outcome uncertain: IO error: No space left on device: \
             While appending to file: /tmp/node-0/group-root/000000.dbtmp: No space left on device",
        );
        assert_eq!(error_class(&enospc), "capacity_exhausted");
        assert_eq!(
            error_class(&io::Error::other(
                "IO error: File too large: /tmp/node-0/000003.log"
            )),
            "capacity_exhausted"
        );
        assert_eq!(
            error_class(&io::Error::other(
                "IO error: Disk quota exceeded: /tmp/node-0/000003.log"
            )),
            "capacity_exhausted"
        );
        let read_only = io::Error::other(
            "RocksDB I/O outcome uncertain: IO error: While open a file for appending: \
             /tmp/node-0/group-root/000003.log: Read-only file system",
        );
        assert_eq!(error_class(&read_only), "permission_denied");
        assert_eq!(
            error_class(&io::Error::other(
                "IO error: While appending: Permission denied"
            )),
            "permission_denied"
        );
    }
}
