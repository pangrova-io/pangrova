//! Bounded in-memory Worker soft telemetry ownership. No Raft entry, snapshot,
//! receipt or per-sample history is created; a process restart/failover starts
//! empty and stays fail-closed until the next exact Ready report.
use meta_protocol::command_model::InstantValue;
use meta_protocol::worker_telemetry_model::{
    WorkerSoftTelemetryRecord, WorkerSoftTelemetrySample, WorkerSoftTelemetryStamp,
};
use std::collections::BTreeMap;

pub(super) const MAX_WORKER_SOFT_TELEMETRY_ENTRIES: usize = 8192;
pub(super) const MAX_WORKER_SOFT_TELEMETRY_BYTES: usize = 8 * 1024 * 1024;

struct Entry {
    record: WorkerSoftTelemetryRecord,
    weight: usize,
}

impl Entry {
    /// ReadIndex authorization finishes before the store lock is acquired.
    /// A delayed report must not roll back a newer authorized binding.
    fn accepts_binding(&self, next: &WorkerSoftTelemetryStamp) -> bool {
        let old = &self.record.binding;
        if next.route.cluster_incarnation != old.route.cluster_incarnation
            || next.observed_at < old.observed_at
            || next.route.directory_revision < old.route.directory_revision
            || next.route.owner_epoch < old.route.owner_epoch
        {
            return false;
        }
        let replacement = old.fence != next.fence;
        if replacement
            && (next.fence.generation <= old.fence.generation
                || next.fence.token <= old.fence.token)
        {
            return false;
        }
        // A transfer advances ownership and the root directory revision.
        // Lease revisions and applied LogIds are local to the issuing group.
        if old.route.group_id != next.route.group_id {
            return next.route.owner_epoch > old.route.owner_epoch
                && next.route.directory_revision > old.route.directory_revision;
        }
        old.applied.at_or_before(next.applied)
            && old.lease_revision <= next.lease_revision
            && (!replacement || old.applied.index < next.lease_revision)
    }
}

pub(super) struct WorkerSoftTelemetryStore {
    entries: BTreeMap<String, Entry>,
    retained_bytes: usize,
}

impl WorkerSoftTelemetryStore {
    pub(super) fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            retained_bytes: 0,
        }
    }

    fn expired(&self, entry: &Entry, observed: InstantValue) -> bool {
        observed >= entry.record.binding.lease_expires_at
    }

    fn remove_entry(&mut self, worker_id: &str) {
        if let Some(entry) = self.entries.remove(worker_id) {
            self.retained_bytes = self.retained_bytes.saturating_sub(entry.weight);
        }
    }

    pub(super) fn remove(&mut self, worker_id: &str) {
        self.remove_entry(worker_id);
    }

    /// Replace the single current entry only for an exact authorized Ready
    /// binding and strictly newer sequence on the same fence.
    pub(super) fn accept(
        &mut self,
        binding: &WorkerSoftTelemetryStamp,
        sample: &WorkerSoftTelemetrySample,
    ) -> bool {
        let record = WorkerSoftTelemetryRecord {
            binding: binding.clone(),
            sample: sample.clone(),
        };
        if record.validate().is_err() {
            return false;
        }
        let Ok(weight) = sample.retained_weight() else {
            return false;
        };
        if let Some(existing) = self.entries.get(&binding.worker_id) {
            if !existing.accepts_binding(binding) {
                return false;
            }
            if self.expired(existing, binding.observed_at) {
                self.remove_entry(&binding.worker_id);
            } else if existing.record.binding.fence == binding.fence
                && sample.sample_sequence <= existing.record.sample.sample_sequence
            {
                return false;
            }
        }
        let previous_weight = self
            .entries
            .get(&binding.worker_id)
            .map_or(0, |entry| entry.weight);
        if (previous_weight == 0 && self.entries.len() >= MAX_WORKER_SOFT_TELEMETRY_ENTRIES)
            || self
                .retained_bytes
                .saturating_sub(previous_weight)
                .saturating_add(weight)
                > MAX_WORKER_SOFT_TELEMETRY_BYTES
        {
            // Bounded opportunistic expiry; the lock never performs unbounded work.
            let expired: Vec<String> = self
                .entries
                .iter()
                .filter(|(_, entry)| self.expired(entry, binding.observed_at))
                .take(32)
                .map(|(worker_id, _)| worker_id.clone())
                .collect();
            for worker_id in expired {
                self.remove_entry(&worker_id);
            }
            let previous_weight = self
                .entries
                .get(&binding.worker_id)
                .map_or(0, |entry| entry.weight);
            if (previous_weight == 0 && self.entries.len() >= MAX_WORKER_SOFT_TELEMETRY_ENTRIES)
                || self
                    .retained_bytes
                    .saturating_sub(previous_weight)
                    .saturating_add(weight)
                    > MAX_WORKER_SOFT_TELEMETRY_BYTES
            {
                return false;
            }
        }
        let previous = self
            .entries
            .insert(binding.worker_id.clone(), Entry { record, weight });
        if let Some(previous) = previous {
            self.retained_bytes = self.retained_bytes.saturating_sub(previous.weight);
        }
        self.retained_bytes = self.retained_bytes.saturating_add(weight);
        true
    }

    /// A renewal can retain an earlier sample but cannot extend its original
    /// lease. Return the sample and its publication limit under the same lock.
    pub(super) fn current(
        &mut self,
        binding: &WorkerSoftTelemetryStamp,
    ) -> Option<(WorkerSoftTelemetrySample, InstantValue)> {
        let existing = self.entries.get(&binding.worker_id)?;
        let old = &existing.record.binding;
        let valid = old.route == binding.route
            && old.generation == binding.generation
            && old.activation_version == binding.activation_version
            && old.fence == binding.fence
            && old.static_revision == binding.static_revision
            && old.static_record_sha256 == binding.static_record_sha256
            && old.lease_revision <= binding.lease_revision
            && old.applied.at_or_before(binding.applied)
            && old.observed_at <= binding.observed_at
            && binding.observed_at < old.lease_expires_at
            && binding.observed_at < binding.lease_expires_at;
        if !valid {
            self.remove_entry(&binding.worker_id);
            return None;
        }
        Some((existing.record.sample.clone(), old.lease_expires_at))
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::{
        command_model::{InstantValue, MetaScopeRoute},
        storage_model::PersistedLogId,
        worker_model::{WORKER_REGISTRY_SCOPE, WorkerFence, WorkerIdentity},
        worker_telemetry_model::{
            WorkerMemoryPressure, WorkerSoftTelemetrySample, WorkerSoftTelemetryStamp,
            WorkerTenantUsage,
        },
    };

    fn instant(second: i64) -> InstantValue {
        InstantValue {
            epoch_second: second,
            nano: 0,
        }
    }
    fn route() -> MetaScopeRoute {
        MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"group".to_vec(),
            scope_id: WORKER_REGISTRY_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 1,
        }
    }
    fn fence(worker_id: &str, generation: u64, token: i64) -> WorkerFence {
        WorkerFence {
            identity: WorkerIdentity {
                worker_id: worker_id.into(),
                admission_domain_id: "00000000-0000-0000-0000-000000000001".into(),
                incarnation_id: format!("00000000-0000-0000-0000-{token:012}"),
            },
            generation,
            token,
        }
    }
    fn binding(
        worker_id: &str,
        f: WorkerFence,
        static_revision: u64,
        lease_revision: u64,
        observed: i64,
    ) -> WorkerSoftTelemetryStamp {
        WorkerSoftTelemetryStamp {
            route: route(),
            generation: 1,
            activation_version: 1,
            applied: PersistedLogId {
                term: 1,
                node_id: 0,
                index: lease_revision.max(10),
            },
            observed_at: instant(observed),
            expires_at: instant(observed + 5),
            worker_id: worker_id.into(),
            fence: f,
            static_revision,
            static_record_sha256: [4; 32],
            lease_revision,
            lease_expires_at: instant(observed + 30),
        }
    }
    fn sample(sequence: u64) -> WorkerSoftTelemetrySample {
        WorkerSoftTelemetrySample {
            memory_pressure: WorkerMemoryPressure::Low,
            cpu_utilization: 0.25,
            in_flight_task_count: 1,
            available_memory_bytes: 1024,
            cached_file_paths: vec!["/cache/a".into()],
            tenant_usage: vec![WorkerTenantUsage {
                tenant_id: "tenant-a".into(),
                memory_bytes: 128,
                active_queries: 1,
            }],
            sample_sequence: sequence,
        }
    }

    #[test]
    fn accepts_only_strictly_newer_sequence_same_fence_and_replaces_on_fence_or_lease_change() {
        let mut store = WorkerSoftTelemetryStore::new();
        let f1 = fence("worker-a", 1, 1);
        let b1 = binding("worker-a", f1.clone(), 2, 10, 10);
        assert!(store.accept(&b1, &sample(5)));
        assert_eq!(store.current(&b1), Some((sample(5), b1.lease_expires_at)));
        assert!(!store.accept(&b1, &sample(5)));
        assert!(!store.accept(&b1, &sample(4)));
        assert_eq!(store.current(&b1), Some((sample(5), b1.lease_expires_at)));
        assert!(store.accept(&b1, &sample(6)));
        assert_eq!(store.current(&b1), Some((sample(6), b1.lease_expires_at)));
        // Renewal changes exact lease revision and replaces the same fence entry.
        let b2 = binding("worker-a", f1.clone(), 2, 12, 11);
        assert!(store.accept(&b2, &sample(7)));
        assert_eq!(store.current(&b2), Some((sample(7), b2.lease_expires_at)));
        assert_eq!(store.current(&b1), None);
        assert_eq!(store.len(), 0);
        // Replacement process fence can reset its own sequence.
        let f2 = fence("worker-a", 2, 2);
        let b3 = binding("worker-a", f2, 1, 13, 12);
        assert!(store.accept(&b3, &sample(1)));
        assert_eq!(store.current(&b3), Some((sample(1), b3.lease_expires_at)));
        assert_eq!(store.len(), 1);
        // A different worker is independent; only one entry per logical worker id.
        let fb = fence("worker-b", 1, 1);
        let bb = binding("worker-b", fb, 1, 10, 10);
        assert!(store.accept(&bb, &sample(1)));
        assert_eq!(store.len(), 2);
        assert_eq!(store.current(&bb), Some((sample(1), bb.lease_expires_at)));
    }

    #[test]
    fn a_delayed_old_process_cannot_replace_a_ready_successor() {
        let mut store = WorkerSoftTelemetryStore::new();
        // Both reports passed authorization while their own process was
        // Ready. Their clock readings can coincide and lock order can flip.
        let old = binding("worker-a", fence("worker-a", 1, 1), 2, 10, 10);
        let current = binding("worker-a", fence("worker-a", 2, 2), 11, 12, 10);
        assert!(store.accept(&old, &sample(90)));
        assert!(store.accept(&current, &sample(1)));
        let bytes = store.retained_bytes;
        assert!(!store.accept(&old, &sample(91)));
        // A later applied cut alone cannot replace a process fence.
        for (generation, token) in [(1, 1), (2, 3), (3, 2)] {
            let stale = binding("worker-a", fence("worker-a", generation, token), 13, 14, 11);
            assert!(!store.accept(&stale, &sample(92)));
        }
        assert_eq!(store.retained_bytes, bytes);
        assert_eq!(
            store.current(&current),
            Some((sample(1), current.lease_expires_at))
        );
        assert!(store.accept(&current, &sample(2)));
    }

    #[test]
    fn higher_sequence_cannot_roll_back_the_authorizing_lease_or_read_cut() {
        let mut store = WorkerSoftTelemetryStore::new();
        let process = fence("worker-a", 1, 1);
        let old = binding("worker-a", process.clone(), 2, 10, 10);
        let renewed = binding("worker-a", process, 2, 12, 11);
        assert!(store.accept(&renewed, &sample(1)));
        assert!(!store.accept(&old, &sample(2)));
        let mut conflicting = renewed.clone();
        conflicting.applied.node_id = 1;
        assert!(!store.accept(&conflicting, &sample(2)));
        let mut stale_lease = renewed.clone();
        stale_lease.lease_revision = old.lease_revision;
        assert!(!store.accept(&stale_lease, &sample(2)));
        let mut earlier = renewed.clone();
        earlier.observed_at = old.observed_at;
        assert!(!store.accept(&earlier, &sample(2)));
        assert_eq!(
            store.current(&renewed),
            Some((sample(1), renewed.lease_expires_at))
        );
        assert!(store.accept(&renewed, &sample(2)));
    }

    #[test]
    fn transfer_orders_reports_by_directory_not_by_unrelated_log_ids() {
        let mut store = WorkerSoftTelemetryStore::new();
        let process = fence("worker-a", 1, 1);
        let old = binding("worker-a", process.clone(), 2, 100, 10);
        let mut moved = binding("worker-a", process, 2, 11, 10);
        moved.route.group_id = b"target".to_vec();
        moved.route.directory_revision = 2;
        moved.route.owner_epoch = 2;
        assert!(store.accept(&old, &sample(1)));
        let mut incomplete = moved.clone();
        incomplete.route.owner_epoch = old.route.owner_epoch;
        assert!(!store.accept(&incomplete, &sample(2)));
        incomplete = moved.clone();
        incomplete.route.directory_revision = old.route.directory_revision;
        assert!(!store.accept(&incomplete, &sample(2)));
        assert!(store.accept(&moved, &sample(2)));
        assert!(!store.accept(&old, &sample(3)));
        assert_eq!(
            store.current(&moved),
            Some((sample(2), moved.lease_expires_at))
        );
    }

    #[test]
    fn removes_sample_on_expiry_retirement_route_change_and_applied_regression() {
        let mut store = WorkerSoftTelemetryStore::new();
        let f = fence("worker-a", 1, 1);
        let b = binding("worker-a", f.clone(), 2, 10, 10);
        assert!(store.accept(&b, &sample(5)));
        // A later lease renewal keeps the same fence/static sample current
        // while the original lease observation is still live.
        let mut renewed = b.clone();
        renewed.observed_at = instant(15);
        renewed.expires_at = instant(40);
        renewed.lease_revision = 11;
        renewed.applied = PersistedLogId {
            term: 1,
            node_id: 0,
            index: 15,
        };
        renewed.lease_expires_at = instant(45);
        assert_eq!(
            store.current(&renewed),
            Some((sample(5), b.lease_expires_at))
        );
        // Real lease expiry removes it.
        let mut lease_expired = renewed.clone();
        lease_expired.observed_at = instant(40);
        lease_expired.expires_at = instant(45);
        assert_eq!(store.current(&lease_expired), None);
        assert_eq!(store.len(), 0);
        assert!(store.accept(&b, &sample(5)));
        // Route activation change never reuses the old sample.
        let mut route_changed = b.clone();
        route_changed.activation_version = 2;
        assert_eq!(store.current(&route_changed), None);
        assert_eq!(store.len(), 0);
        assert!(store.accept(&b, &sample(5)));
        // Applied regression on the same cut is stale.
        let mut regressed = b.clone();
        regressed.applied = PersistedLogId {
            term: 0,
            node_id: 0,
            index: 5,
        };
        assert_eq!(store.current(&regressed), None);
        assert_eq!(store.len(), 0);
        // Explicit retirement removal (used when Coordinator current lease is absent/retired).
        assert!(store.accept(&b, &sample(5)));
        store.remove("worker-a");
        assert_eq!(store.len(), 0);
    }

    #[test]
    fn fresh_store_after_restart_or_failover_is_absent_until_next_report() {
        let mut first = WorkerSoftTelemetryStore::new();
        let f = fence("worker-a", 1, 1);
        let b = binding("worker-a", f, 2, 10, 10);
        assert!(first.accept(&b, &sample(5)));
        assert_eq!(first.current(&b), Some((sample(5), b.lease_expires_at)));
        drop(first);
        let mut restarted = WorkerSoftTelemetryStore::new();
        assert_eq!(restarted.len(), 0);
        assert_eq!(restarted.current(&b), None);
        assert!(restarted.accept(&b, &sample(6)));
        assert_eq!(restarted.current(&b), Some((sample(6), b.lease_expires_at)));
    }

    #[test]
    fn rejects_invalid_sample_or_binding_without_refusing_previous_valid_entry() {
        let mut store = WorkerSoftTelemetryStore::new();
        let f = fence("worker-a", 1, 1);
        let b = binding("worker-a", f, 2, 10, 10);
        assert!(store.accept(&b, &sample(5)));
        let mut bad = sample(6);
        bad.cpu_utilization = f64::NAN;
        assert!(!store.accept(&b, &bad));
        assert_eq!(store.current(&b), Some((sample(5), b.lease_expires_at)));
        let mut wrong_route = b.clone();
        wrong_route.route.scope_id = b"system/other/v1".to_vec();
        assert!(!store.accept(&wrong_route, &sample(6)));
        assert_eq!(store.current(&b), Some((sample(5), b.lease_expires_at)));
    }
}
