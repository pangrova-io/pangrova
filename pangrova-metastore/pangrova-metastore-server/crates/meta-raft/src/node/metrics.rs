//! Per-group counts from OpenRaft's own callbacks. The core thread only
//! updates fixed counters. Sampling never submits a Raft command.
use super::RunningGroup;
use openraft::metrics::MetricsRecorder;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[derive(Debug, Default)]
struct Batches {
    batches: AtomicU64,
    entries: AtomicU64,
}

impl Batches {
    fn record(&self, entries: u64) {
        self.entries.fetch_add(entries, Relaxed);
        self.batches.fetch_add(1, Relaxed);
    }
}

#[derive(Debug, Default)]
pub(super) struct Activity {
    write: Batches,
    append: Batches,
    apply: Batches,
    vote_requests: AtomicU64,
    append_requests: AtomicU64,
    heartbeat_rounds: AtomicU64,
}

impl MetricsRecorder for Activity {
    fn record_write_batch(&self, entries: u64) {
        self.write.record(entries);
    }

    fn record_append_batch(&self, entries: u64) {
        self.append.record(entries);
    }

    fn record_apply_batch(&self, entries: u64) {
        self.apply.record(entries);
    }

    fn increment_vote(&self) {
        self.vote_requests.fetch_add(1, Relaxed);
    }

    fn increment_append(&self) {
        self.append_requests.fetch_add(1, Relaxed);
    }

    fn increment_heartbeat(&self) {
        self.heartbeat_rounds.fetch_add(1, Relaxed);
    }

    // Keep gauges on RunningGroup::metrics. The recorder omits absent
    // gauges, so a second copy here could retain a stale term or log index.
    fn set_current_term(&self, _: u64) {}
    fn set_last_log_index(&self, _: u64) {}
    fn set_committed_index(&self, _: u64) {}
    fn set_applied_index(&self, _: u64) {}
    fn set_snapshot_index(&self, _: u64) {}
    fn set_purged_index(&self, _: u64) {}
    fn set_server_state(&self, _: u8) {}
}

impl RunningGroup {
    /// Independently sampled local counters since recorder installation.
    /// A proposed or appended entry carries no proof of commit or application.
    pub fn activity_counters(&self) -> impl Iterator<Item = (&'static str, u64)> {
        let activity = &self.activity;
        [
            (
                "leader_write_batches_total",
                activity.write.batches.load(Relaxed),
            ),
            (
                "leader_write_entries_total",
                activity.write.entries.load(Relaxed),
            ),
            (
                "storage_append_batches_total",
                activity.append.batches.load(Relaxed),
            ),
            (
                "storage_append_entries_total",
                activity.append.entries.load(Relaxed),
            ),
            ("apply_batches_total", activity.apply.batches.load(Relaxed)),
            (
                "applied_entries_total",
                activity.apply.entries.load(Relaxed),
            ),
            ("vote_requests_total", activity.vote_requests.load(Relaxed)),
            (
                "append_requests_total",
                activity.append_requests.load(Relaxed),
            ),
            (
                "heartbeat_rounds_total",
                activity.heartbeat_rounds.load(Relaxed),
            ),
        ]
        .into_iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn callbacks_count_request_kinds_and_batch_sizes_independently() {
        let activity = Activity::default();
        let recorder: &dyn MetricsRecorder = &activity;
        recorder.record_write_batch(2);
        recorder.record_write_batch(3);
        recorder.record_append_batch(7);
        recorder.record_apply_batch(4);
        recorder.record_apply_batch(1);
        recorder.record_apply_batch(3);
        recorder.increment_vote();
        recorder.increment_append();
        recorder.increment_append();
        for _ in 0..3 {
            recorder.increment_heartbeat();
        }
        recorder.set_committed_index(100);
        recorder.set_applied_index(90);
        recorder.set_server_state(4);
        assert_eq!(activity.write.batches.load(Relaxed), 2);
        assert_eq!(activity.write.entries.load(Relaxed), 5);
        assert_eq!(activity.append.batches.load(Relaxed), 1);
        assert_eq!(activity.append.entries.load(Relaxed), 7);
        assert_eq!(activity.apply.batches.load(Relaxed), 3);
        assert_eq!(activity.apply.entries.load(Relaxed), 8);
        assert_eq!(activity.vote_requests.load(Relaxed), 1);
        assert_eq!(activity.append_requests.load(Relaxed), 2);
        assert_eq!(activity.heartbeat_rounds.load(Relaxed), 3);
    }
}
