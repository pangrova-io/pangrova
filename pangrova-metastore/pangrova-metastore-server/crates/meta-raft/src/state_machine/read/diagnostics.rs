//! A bounded, process-local sample of failed ReadIndex operations. The host
//! owns serialization and nonblocking output. No request or error text crosses
//! this boundary, and successful reads do not touch diagnostics.
use crate::ActualRaft;
use meta_protocol::storage_model::PersistedLogId;
use openraft::{async_runtime::WatchReceiver, Instant as _};
use std::{
    io,
    sync::{
        atomic::{AtomicU64, Ordering},
        OnceLock,
    },
    time::Instant,
};

/// Metrics are a later sample for diagnosis only. The barrier and selected
/// log IDs, when present, come from the actual failed operation.
#[derive(Clone, Copy, Debug)]
pub struct ReadDiagnostic {
    pub stage: &'static str,
    pub node_id: u64,
    pub term: u64,
    pub leader: Option<u64>,
    pub quorum_ack_age_ms: Option<u64>,
    pub committed: Option<u64>,
    pub applied: Option<u64>,
    pub barrier: Option<PersistedLogId>,
    pub selected: Option<PersistedLogId>,
}

type Sink = fn(ReadDiagnostic);
static SINK: OnceLock<Sink> = OnceLock::new();

/// Register the process host's nonblocking diagnostic channel.
pub fn install_read_diagnostics(sink: fn(ReadDiagnostic)) -> io::Result<()> {
    install(&SINK, sink)
}

fn install(slot: &OnceLock<Sink>, sink: Sink) -> io::Result<()> {
    if std::ptr::fn_addr_eq(*slot.get_or_init(|| sink), sink) {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "read diagnostics already installed",
        ))
    }
}

pub(super) struct Stage {
    name: &'static str,
    last_second: AtomicU64,
}

pub(super) static FORWARD: Stage = Stage::new("forward_to_leader");
pub(super) static NO_QUORUM: Stage = Stage::new("no_quorum");
pub(super) static FATAL: Stage = Stage::new("raft_stopped");
pub(super) static BARRIER_TIMEOUT: Stage = Stage::new("barrier_timeout");
pub(super) static VIEW_TIMEOUT: Stage = Stage::new("view_timeout");
pub(super) static VIEW_STOPPED: Stage = Stage::new("view_stopped");
pub(super) static VIEW_ERROR: Stage = Stage::new("view_io");
pub(super) static NO_APPLIED: Stage = Stage::new("missing_applied");
pub(super) static MISMATCH: Stage = Stage::new("applied_mismatch");
pub(super) static CLOCK: Stage = Stage::new("read_clock");
pub(super) static DOMAIN: Stage = Stage::new("domain_unavailable");

impl Stage {
    const fn new(name: &'static str) -> Self {
        Self {
            name,
            last_second: AtomicU64::new(0),
        }
    }

    // One sample per stage per elapsed second, independent of wall clock.
    // Follower traffic cannot suppress evidence of a different failure.
    fn admit(&self, second: u64) -> bool {
        let last = self.last_second.load(Ordering::Relaxed);
        second > last
            && self
                .last_second
                .compare_exchange(last, second, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
    }

    pub(super) fn report(
        &self,
        raft: &ActualRaft,
        barrier: Option<PersistedLogId>,
        selected: Option<PersistedLogId>,
    ) {
        static START: OnceLock<Instant> = OnceLock::new();
        let Some(sink) = SINK.get() else { return };
        if !self.admit(
            START
                .get_or_init(Instant::now)
                .elapsed()
                .as_secs()
                .saturating_add(1),
        ) {
            return;
        }
        let event = {
            let receiver = raft.metrics();
            let sample = receiver.borrow_watched();
            ReadDiagnostic {
                stage: self.name,
                node_id: sample.id,
                term: sample.current_term,
                leader: sample.current_leader,
                quorum_ack_age_ms: sample
                    .last_quorum_acked
                    .as_ref()
                    .and_then(|stamp| u64::try_from(stamp.elapsed().as_millis()).ok()),
                committed: sample.local_committed.as_ref().map(|id| id.index),
                applied: sample.last_applied.as_ref().map(|id| id.index),
                barrier,
                selected,
            }
        };
        sink(event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registration_cannot_replace_the_host() {
        fn first(_: ReadDiagnostic) {}
        fn second(_: ReadDiagnostic) {
            panic!("unexpected diagnostic receiver")
        }
        let slot = OnceLock::new();
        install(&slot, first).unwrap();
        install(&slot, first).unwrap();
        assert_eq!(
            install(&slot, second).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        install(&slot, first).unwrap();
    }

    #[test]
    fn failures_are_limited_independently_by_stage() {
        let forward = Stage::new("forward");
        let view = Stage::new("view");
        assert!(forward.admit(1));
        assert!(!forward.admit(1));
        assert!(view.admit(1));
        assert!(forward.admit(2));
        assert!(!forward.admit(1));
        assert!(!forward.admit(2));
    }
}
