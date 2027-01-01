//! Bounded, advisory Worker soft resource telemetry. This is never a durable
//! Worker membership record, Raft entry, snapshot value, receipt or historical
//! per-task log. Every sample is bound to one exact current Ready Worker fence,
//! immutable static record, lease revision and selected registry read cut.
use crate::command::{InstantValue, MetaScopeRoute};
use crate::storage::{CodecError, PersistedLogId};
use crate::worker::{self, WorkerFence, WORKER_REGISTRY_SCOPE};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub const MAX_SOFT_TELEMETRY_CACHED_PATHS: usize = 256;
pub const MAX_SOFT_TELEMETRY_TENANTS: usize = 256;
pub const MAX_SOFT_TELEMETRY_TEXT_CHARS: usize = 1024;
pub const MAX_SOFT_TELEMETRY_SAMPLE_BYTES: usize = 64 * 1024;
const SAMPLE_BASE_BYTES: usize = 512;
const PATH_OVERHEAD_BYTES: usize = 96;
const TENANT_OVERHEAD_BYTES: usize = 160;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum WorkerMemoryPressure {
    None,
    Low,
    Medium,
    High,
    Critical,
}

impl WorkerMemoryPressure {
    pub fn name(self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::Low => "LOW",
            Self::Medium => "MEDIUM",
            Self::High => "HIGH",
            Self::Critical => "CRITICAL",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WorkerTenantUsage {
    pub tenant_id: String,
    pub memory_bytes: u64,
    pub active_queries: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkerSoftTelemetrySample {
    pub memory_pressure: WorkerMemoryPressure,
    pub cpu_utilization: f64,
    pub in_flight_task_count: u32,
    pub available_memory_bytes: u64,
    pub cached_file_paths: Vec<String>,
    pub tenant_usage: Vec<WorkerTenantUsage>,
    pub sample_sequence: u64,
}

fn valid_text(value: &str) -> bool {
    let chars = value.chars().count();
    chars > 0
        && chars <= MAX_SOFT_TELEMETRY_TEXT_CHARS
        && !value.contains('\0')
        && !value.trim().is_empty()
}

impl WorkerSoftTelemetrySample {
    /// Strict bound and canonical scalar validation for every transport and
    /// in-memory admission. No sample can grow without a finite ceiling.
    pub fn validate(&self) -> Result<(), CodecError> {
        if self.sample_sequence == 0
            || !self.cpu_utilization.is_finite()
            || !(0.0..=1.0).contains(&self.cpu_utilization)
            || self.in_flight_task_count > i32::MAX as u32
            || self.available_memory_bytes > i64::MAX as u64
            || self.cached_file_paths.len() > MAX_SOFT_TELEMETRY_CACHED_PATHS
            || self.tenant_usage.len() > MAX_SOFT_TELEMETRY_TENANTS
        {
            return Err(CodecError::Bounds);
        }
        let mut weight = SAMPLE_BASE_BYTES;
        for path in &self.cached_file_paths {
            if !valid_text(path) {
                return Err(CodecError::Bounds);
            }
            weight = weight
                .checked_add(
                    PATH_OVERHEAD_BYTES
                        .checked_add(path.len())
                        .ok_or(CodecError::Bounds)?,
                )
                .ok_or(CodecError::Bounds)?;
        }
        let mut tenants = BTreeSet::new();
        for tenant in &self.tenant_usage {
            if !valid_text(&tenant.tenant_id)
                || tenant.memory_bytes > i64::MAX as u64
                || tenant.active_queries > i32::MAX as u32
                || !tenants.insert(tenant.tenant_id.as_str())
            {
                return Err(CodecError::Bounds);
            }
            weight = weight
                .checked_add(
                    TENANT_OVERHEAD_BYTES
                        .checked_add(tenant.tenant_id.len())
                        .ok_or(CodecError::Bounds)?,
                )
                .ok_or(CodecError::Bounds)?;
        }
        if weight > MAX_SOFT_TELEMETRY_SAMPLE_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }

    /// Conservative bounded retained weight used by the one current-entry store.
    pub fn retained_weight(&self) -> Result<usize, CodecError> {
        self.validate()?;
        let mut weight = SAMPLE_BASE_BYTES;
        for path in &self.cached_file_paths {
            weight += PATH_OVERHEAD_BYTES + path.len();
        }
        for tenant in &self.tenant_usage {
            weight += TENANT_OVERHEAD_BYTES + tenant.tenant_id.len();
        }
        Ok(weight)
    }
}

/// Exact current binding for one accepted sample. A changed fence, static
/// record, lease revision, route or generation can never reuse an older entry.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WorkerSoftTelemetryStamp {
    pub route: MetaScopeRoute,
    pub generation: u64,
    pub activation_version: u64,
    pub applied: PersistedLogId,
    pub observed_at: InstantValue,
    pub expires_at: InstantValue,
    pub worker_id: String,
    pub fence: WorkerFence,
    pub static_revision: u64,
    pub static_record_sha256: [u8; 32],
    pub lease_revision: u64,
    pub lease_expires_at: InstantValue,
}

impl WorkerSoftTelemetryStamp {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.route.validate()?;
        if self.route.scope_id != WORKER_REGISTRY_SCOPE
            || self.generation == 0
            || self.activation_version == 0
            || self.applied.index == 0
            || self.worker_id.is_empty()
            || self.worker_id.chars().count() > 128
            || self.worker_id.contains('\0')
            || self.static_revision == 0
            || self.static_revision > self.lease_revision
            || self.static_record_sha256 == [0; 32]
            || self.lease_revision == 0
            || self.lease_revision > self.applied.index
        {
            return Err(CodecError::Bounds);
        }
        self.fence.validate()?;
        if self.fence.identity.worker_id != self.worker_id {
            return Err(CodecError::Inconsistent);
        }
        self.observed_at.validate()?;
        self.expires_at.validate()?;
        self.lease_expires_at.validate()?;
        if self.observed_at >= self.expires_at || self.observed_at >= self.lease_expires_at {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }

    pub fn worker_member_exists(&self) -> Result<(), CodecError> {
        worker::registration_key(1, WORKER_REGISTRY_SCOPE, &self.fence.identity)?;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkerSoftTelemetryRecord {
    pub binding: WorkerSoftTelemetryStamp,
    pub sample: WorkerSoftTelemetrySample,
}

impl WorkerSoftTelemetryRecord {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.binding.validate()?;
        self.binding.worker_member_exists()?;
        self.sample.validate()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::PersistedLogId;
    use crate::worker::WorkerIdentity;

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
    fn instant(second: i64) -> InstantValue {
        InstantValue {
            epoch_second: second,
            nano: 0,
        }
    }
    fn fence() -> WorkerFence {
        WorkerFence {
            identity: WorkerIdentity {
                worker_id: "worker-a".into(),
                admission_domain_id: "00000000-0000-0000-0000-000000000001".into(),
                incarnation_id: "00000000-0000-0000-0000-000000000002".into(),
            },
            generation: 1,
            token: 1,
        }
    }
    fn sample() -> WorkerSoftTelemetrySample {
        WorkerSoftTelemetrySample {
            memory_pressure: WorkerMemoryPressure::Low,
            cpu_utilization: 0.25,
            in_flight_task_count: 2,
            available_memory_bytes: 1024,
            cached_file_paths: vec!["/cache/a".into()],
            tenant_usage: vec![WorkerTenantUsage {
                tenant_id: "tenant-a".into(),
                memory_bytes: 128,
                active_queries: 1,
            }],
            sample_sequence: 7,
        }
    }
    fn binding() -> WorkerSoftTelemetryStamp {
        WorkerSoftTelemetryStamp {
            route: route(),
            generation: 1,
            activation_version: 1,
            applied: PersistedLogId {
                term: 1,
                node_id: 0,
                index: 10,
            },
            observed_at: instant(10),
            expires_at: instant(20),
            worker_id: "worker-a".into(),
            fence: fence(),
            static_revision: 2,
            static_record_sha256: [3; 32],
            lease_revision: 10,
            lease_expires_at: instant(30),
        }
    }

    #[test]
    fn soft_telemetry_bounds_reject_invalid_scalar_text_collection_and_weight() {
        let good = sample();
        assert_eq!(good.validate(), Ok(()));
        assert!(good.retained_weight().unwrap() <= MAX_SOFT_TELEMETRY_SAMPLE_BYTES);
        for cpu in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.01, 1.01] {
            let mut bad = sample();
            bad.cpu_utilization = cpu;
            assert!(bad.validate().is_err());
        }
        let mut bad = sample();
        bad.sample_sequence = 0;
        assert!(bad.validate().is_err());
        let mut bad = sample();
        bad.in_flight_task_count = i32::MAX as u32 + 1;
        assert!(bad.validate().is_err());
        let mut bad = sample();
        bad.available_memory_bytes = i64::MAX as u64 + 1;
        assert!(bad.validate().is_err());
        let mut bad = sample();
        bad.cached_file_paths = vec!["/a".into(); MAX_SOFT_TELEMETRY_CACHED_PATHS + 1];
        assert!(bad.validate().is_err());
        let mut bad = sample();
        bad.cached_file_paths = vec![" ".into()];
        assert!(bad.validate().is_err());
        let mut bad = sample();
        bad.cached_file_paths = vec!["x".repeat(MAX_SOFT_TELEMETRY_TEXT_CHARS + 1)];
        assert!(bad.validate().is_err());
        let mut bad = sample();
        bad.cached_file_paths = vec!["a".repeat(MAX_SOFT_TELEMETRY_TEXT_CHARS)];
        assert!(bad.validate().is_ok());
        let mut bad = sample();
        bad.tenant_usage = vec![
            WorkerTenantUsage {
                tenant_id: "tenant-a".into(),
                memory_bytes: 0,
                active_queries: 0
            };
            MAX_SOFT_TELEMETRY_TENANTS + 1
        ];
        assert!(bad.validate().is_err());
        let mut bad = sample();
        bad.tenant_usage = vec![
            sample().tenant_usage[0].clone(),
            sample().tenant_usage[0].clone(),
        ];
        assert!(bad.validate().is_err());
        let mut bad = sample();
        bad.tenant_usage = vec![WorkerTenantUsage {
            tenant_id: "\t".into(),
            memory_bytes: 0,
            active_queries: 0,
        }];
        assert!(bad.validate().is_err());
        let mut bad = sample();
        bad.tenant_usage = vec![WorkerTenantUsage {
            tenant_id: "tenant-a".into(),
            memory_bytes: i64::MAX as u64 + 1,
            active_queries: 0,
        }];
        assert!(bad.validate().is_err());
        let mut bad = sample();
        bad.tenant_usage = vec![WorkerTenantUsage {
            tenant_id: "tenant-a".into(),
            memory_bytes: 0,
            active_queries: i32::MAX as u32 + 1,
        }];
        assert!(bad.validate().is_err());
        // Individually legal entries whose combined conservative retained weight exceeds 64 KiB.
        let mut wide = sample();
        wide.cached_file_paths = (0..MAX_SOFT_TELEMETRY_CACHED_PATHS)
            .map(|i| format!("{i:02}-{}", "x".repeat(180)))
            .collect();
        assert!(wide
            .cached_file_paths
            .iter()
            .all(|p| p.chars().count() <= MAX_SOFT_TELEMETRY_TEXT_CHARS));
        assert!(wide.validate().is_err());
        let mut multibyte = sample();
        multibyte.cached_file_paths = vec!["\u{1f600}".repeat(MAX_SOFT_TELEMETRY_TEXT_CHARS); 24];
        assert!(multibyte
            .cached_file_paths
            .iter()
            .all(|p| p.chars().count() <= MAX_SOFT_TELEMETRY_TEXT_CHARS));
        assert!(multibyte.validate().is_err());
    }

    #[test]
    fn soft_telemetry_binding_requires_exact_fence_route_static_lease_and_observation() {
        let good = binding();
        assert_eq!(good.validate(), Ok(()));
        assert_eq!(
            WorkerSoftTelemetryRecord {
                binding: good.clone(),
                sample: sample()
            }
            .validate(),
            Ok(())
        );
        let mut bad = good.clone();
        bad.route.scope_id = b"system/other/v1".to_vec();
        assert!(bad.validate().is_err());
        let mut bad = good.clone();
        bad.generation = 0;
        assert!(bad.validate().is_err());
        let mut bad = good.clone();
        bad.worker_id = "worker-b".into();
        assert!(bad.validate().is_err());
        let mut bad = good.clone();
        bad.fence.identity.worker_id = "worker-b".into();
        assert!(bad.validate().is_err());
        let mut bad = good.clone();
        bad.static_record_sha256 = [0; 32];
        assert!(bad.validate().is_err());
        let mut bad = good.clone();
        bad.static_revision = 11;
        bad.lease_revision = 10;
        assert!(bad.validate().is_err());
        let mut bad = good.clone();
        bad.lease_revision = 11;
        assert!(bad.validate().is_err());
        let mut bad = good.clone();
        bad.observed_at = bad.expires_at;
        assert!(bad.validate().is_err());
        let mut bad = good.clone();
        bad.observed_at = bad.lease_expires_at;
        assert!(bad.validate().is_err());
        let mut bad = good.clone();
        bad.applied.index = 0;
        assert!(bad.validate().is_err());
        let mut bad = good;
        bad.fence.generation = 0;
        assert!(bad.validate().is_err());
    }
}
