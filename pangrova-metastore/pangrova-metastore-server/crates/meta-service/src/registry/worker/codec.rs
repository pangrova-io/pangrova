//! Exact canonical generated RPC conversion for the original Worker authority.
use super::super::watch::{cut, position};
use crate::codec::{
    invalid, log, require_sha256_bytes, required, route, time, wire_log, wire_route, wire_time,
};
use meta_protocol::{
    command_model::MetaScopeRoute,
    rpc as wire,
    watch_model::{WatchCursor, WatchPosition},
    worker_model::*,
    worker_telemetry_model::{
        self as telemetry, WorkerMemoryPressure, WorkerSoftTelemetrySample, WorkerTenantUsage,
    },
};
use meta_raft::state_machine::WorkerReadRevision;
use tonic::Status;
mod registration;
use registration::{decode_registration, encode_registration};

pub(super) fn identity(w: wire::WorkerProcessIdentity) -> WorkerIdentity {
    WorkerIdentity {
        worker_id: w.worker_id,
        admission_domain_id: w.admission_domain_id,
        incarnation_id: w.incarnation_id,
    }
}
fn ident(w: WorkerIdentity) -> wire::WorkerProcessIdentity {
    wire::WorkerProcessIdentity {
        worker_id: w.worker_id,
        admission_domain_id: w.admission_domain_id,
        incarnation_id: w.incarnation_id,
    }
}
pub(super) fn fence(w: wire::WorkerProcessFence) -> Result<WorkerFence, Status> {
    let v = WorkerFence {
        identity: identity(required(w.identity, "worker identity")?),
        generation: required(w.generation, "worker generation")?,
        token: required(w.fencing_token, "worker token")?,
    };
    v.validate().map_err(|_| invalid("invalid worker fence"))?;
    Ok(v)
}
pub(crate) fn wire_fence(v: WorkerFence) -> wire::WorkerProcessFence {
    wire::WorkerProcessFence {
        identity: Some(ident(v.identity)),
        generation: Some(v.generation),
        fencing_token: Some(v.token),
    }
}
pub(super) fn mutation(
    w: wire::WorkerMutationRequest,
) -> Result<(MetaScopeRoute, WorkerIntent, [u8; 32]), Status> {
    use wire::worker_mutation_request::Action as A;
    let route = route(required(w.route, "worker route")?)?;
    let absolute_deadline = time(required(w.absolute_deadline, "worker deadline")?)?;
    let action = match required(w.action, "worker action")? {
        A::Register(a) => WorkerAction::Register {
            mode: RegisterMode::Initial,
            expected: None,
            registration: decode_registration(required(a.registration, "registration")?)?,
            lease_millis: required(a.lease_millis, "lease")?,
        },
        A::Refresh(a) => WorkerAction::Register {
            mode: RegisterMode::Refresh,
            expected: Some(fence(required(a.expected, "expected fence")?)?),
            registration: decode_registration(required(a.registration, "registration")?)?,
            lease_millis: required(a.lease_millis, "lease")?,
        },
        A::Replace(a) => WorkerAction::Register {
            mode: RegisterMode::Replace,
            expected: Some(fence(required(
                a.expected_predecessor,
                "predecessor fence",
            )?)?),
            registration: decode_registration(required(a.registration, "registration")?)?,
            lease_millis: required(a.lease_millis, "lease")?,
        },
        A::Renew(a) => WorkerAction::Renew {
            expected: fence(required(a.expected, "expected fence")?)?,
            lease_millis: required(a.lease_millis, "lease")?,
        },
        A::MarkReady(a) => WorkerAction::MarkReady {
            expected: fence(required(a.expected, "expected fence")?)?,
            registration_revision: required(a.registration_revision, "registration revision")?,
            registration_record_sha256: require_sha256_bytes(a.registration_record_sha256)?,
        },
        A::BeginDrain(a) => WorkerAction::BeginDrain {
            expected: fence(required(a.expected, "expected fence")?)?,
        },
        A::Unregister(a) => WorkerAction::Unregister {
            expected: fence(required(a.expected, "expected fence")?)?,
        },
    };
    let identity = match &action {
        WorkerAction::Register { registration, .. } => registration.identity.clone(),
        WorkerAction::Renew { expected, .. }
        | WorkerAction::MarkReady { expected, .. }
        | WorkerAction::BeginDrain { expected }
        | WorkerAction::Unregister { expected } => expected.identity.clone(),
    };
    let intent = WorkerIntent {
        scope_id: route.scope_id.clone(),
        operation_id: w.operation_id,
        identity,
        action,
        absolute_deadline,
    };
    let digest = require_sha256_bytes(w.intent_sha256)?;
    if intent
        .digest()
        .map_err(|_| invalid("invalid canonical worker intent"))?
        != digest
    {
        return Err(invalid("worker intent digest mismatch"));
    }
    Ok((route, intent, digest))
}
pub(super) fn lease(v: WorkerLeaseRecord) -> wire::WorkerLease {
    wire::WorkerLease {
        fence: Some(wire_fence(v.fence)),
        revision: Some(v.revision),
        registration_revision: Some(v.registration_revision),
        registration_record_sha256: v.registration_record_sha256.to_vec(),
        lifecycle: match v.lifecycle {
            WorkerLifecycle::Registered => 1,
            WorkerLifecycle::Ready => 2,
            WorkerLifecycle::Draining => 3,
            WorkerLifecycle::Retired => 4,
        },
        committed_expires_at: Some(wire_time(v.expires_at)),
    }
}
pub(super) fn receipt(v: WorkerReceipt) -> wire::WorkerMutationReceipt {
    use wire::worker_mutation_receipt::Outcome as O;
    use wire::worker_mutation_rejected::Reason as R;
    let outcome = match v.outcome {
        WorkerOutcome::NotAdmitted => O::NotAdmitted(wire::WorkerNotAdmitted {}),
        WorkerOutcome::Rejected(r) => O::Rejected(wire::WorkerMutationRejected {
            reason: match r {
                WorkerRejection::StaleRoute => R::StaleRoute,
                WorkerRejection::Fenced => R::Fenced,
                WorkerRejection::Absent => R::Absent,
                WorkerRejection::Conflict => R::Conflict,
                WorkerRejection::Capacity => R::Capacity,
                WorkerRejection::QualificationMismatch => R::QualificationMismatch,
                WorkerRejection::InvalidTransition => R::InvalidTransition,
            } as i32,
        }),
        WorkerOutcome::Member {
            fence,
            lifecycle,
            registered_at,
            expires_at,
            registration_payload_sha256,
            registration_revision,
            registration_record_sha256,
            qualified_worker_pool_id,
        } => O::Member(wire::WorkerMemberApplied {
            lease: Some(lease(WorkerLeaseRecord {
                fence,
                lifecycle,
                expires_at,
                registration_revision,
                registration_record_sha256,
                revision: v.applied_revision,
            })),
            registered_at: Some(wire_time(registered_at)),
            registration_payload_sha256: registration_payload_sha256.to_vec(),
            qualified_worker_pool_id,
        }),
    };
    wire::WorkerMutationReceipt {
        operation_id: v.operation_id,
        intent_sha256: v.intent_sha256.to_vec(),
        applied_revision: Some(v.applied_revision),
        absolute_deadline: Some(wire_time(v.absolute_deadline)),
        outcome: Some(outcome),
    }
}
pub(super) fn member(
    v: WorkerMember,
    transport_fenced: bool,
) -> Result<wire::WorkerMemberObservation, Status> {
    let (r, l) = v
        .split_records()
        .map_err(|_| Status::internal("invalid selected worker member"))?;
    Ok(wire::WorkerMemberObservation {
        registration: Some(encode_registration(r.registration)),
        lease: Some(lease(l)),
        registered_at: Some(wire_time(r.registered_at)),
        qualified_worker_pool_id: r.qualified_worker_pool_id,
        transport_fenced: Some(transport_fenced),
    })
}
pub(super) fn fenced(v: WorkerFence) -> wire::WorkerFenced {
    wire::WorkerFenced {
        expected: Some(wire_fence(v)),
    }
}
pub(super) fn cursor(v: WatchCursor, activation_version: u64) -> wire::WorkerWatchCursor {
    wire::WorkerWatchCursor {
        route: Some(wire_route(v.route)),
        generation: Some(v.generation),
        applied: Some(wire_log(v.applied)),
        after: v.after.map(position),
        sealed_token: Vec::new(),
        activation_version: Some(activation_version),
    }
}
pub(super) fn parse_cursor(v: &wire::WorkerWatchCursor) -> Result<(WatchCursor, u64), Status> {
    let after = match v.after.clone() {
        None => None,
        Some(p) => Some(WatchPosition {
            sequence: required(p.sequence, "watch sequence")?,
            log: log(required(p.producing_log, "watch full event log")?)?,
        }),
    };
    Ok((
        WatchCursor {
            route: route(required(v.route.clone(), "watch route")?)?,
            generation: required(v.generation, "watch generation")?,
            applied: log(required(v.applied.clone(), "watch full applied log")?)?,
            after,
        },
        required(v.activation_version, "watch activation")?,
    ))
}
pub(super) fn peer_identity_cut(
    v: &meta_raft::state_machine::WorkerPeerIdentityObservation,
) -> wire::WorkerReadCut {
    cut(WorkerReadRevision {
        route: v.route.clone(),
        generation: v.generation,
        activation_version: v.activation_version,
        applied: v.applied,
        observed_at: v.observed_at,
        expires_at: v.expires_at,
    })
}
pub(super) fn decode_soft_telemetry(
    w: wire::WorkerSoftTelemetry,
) -> Result<WorkerSoftTelemetrySample, Status> {
    use telemetry::{
        MAX_SOFT_TELEMETRY_CACHED_PATHS, MAX_SOFT_TELEMETRY_TENANTS, MAX_SOFT_TELEMETRY_TEXT_CHARS,
    };
    if w.cached_file_paths.len() > MAX_SOFT_TELEMETRY_CACHED_PATHS
        || w.tenant_usage.len() > MAX_SOFT_TELEMETRY_TENANTS
    {
        return Err(invalid("worker soft telemetry collection bound"));
    }
    if w.cached_file_paths
        .iter()
        .any(|p| p.chars().count() > MAX_SOFT_TELEMETRY_TEXT_CHARS)
        || w.tenant_usage
            .iter()
            .any(|t| t.tenant_id.chars().count() > MAX_SOFT_TELEMETRY_TEXT_CHARS)
    {
        return Err(invalid("worker soft telemetry text bound"));
    }
    let pressure = match wire::WorkerMemoryPressure::try_from(w.memory_pressure)
        .map_err(|_| invalid("worker memory pressure"))?
    {
        wire::WorkerMemoryPressure::None => WorkerMemoryPressure::None,
        wire::WorkerMemoryPressure::Low => WorkerMemoryPressure::Low,
        wire::WorkerMemoryPressure::Medium => WorkerMemoryPressure::Medium,
        wire::WorkerMemoryPressure::High => WorkerMemoryPressure::High,
        wire::WorkerMemoryPressure::Critical => WorkerMemoryPressure::Critical,
        wire::WorkerMemoryPressure::Unspecified => return Err(invalid("worker memory pressure")),
    };
    let available_memory_bytes = u64::try_from(w.available_memory_bytes)
        .map_err(|_| invalid("non-negative available memory bytes"))?;
    if w.in_flight_task_count > i32::MAX as u32 {
        return Err(invalid("non-negative in-flight task count"));
    }
    let mut tenant_usage = Vec::with_capacity(w.tenant_usage.len());
    for t in w.tenant_usage {
        if t.active_queries > i32::MAX as u32 {
            return Err(invalid("non-negative active queries"));
        }
        tenant_usage.push(WorkerTenantUsage {
            tenant_id: t.tenant_id,
            memory_bytes: u64::try_from(t.memory_bytes)
                .map_err(|_| invalid("non-negative tenant memory bytes"))?,
            active_queries: t.active_queries,
        });
    }
    let sample = WorkerSoftTelemetrySample {
        memory_pressure: pressure,
        cpu_utilization: w.cpu_utilization,
        in_flight_task_count: w.in_flight_task_count,
        available_memory_bytes,
        cached_file_paths: w.cached_file_paths,
        tenant_usage,
        sample_sequence: w.sample_sequence,
    };
    sample
        .validate()
        .map_err(|_| invalid("worker soft telemetry bounds"))?;
    Ok(sample)
}
pub(super) fn encode_soft_telemetry(
    s: &WorkerSoftTelemetrySample,
) -> Result<wire::WorkerSoftTelemetry, Status> {
    s.validate()
        .map_err(|_| Status::internal("invalid stored worker soft telemetry"))?;
    let pressure = match s.memory_pressure {
        WorkerMemoryPressure::None => wire::WorkerMemoryPressure::None,
        WorkerMemoryPressure::Low => wire::WorkerMemoryPressure::Low,
        WorkerMemoryPressure::Medium => wire::WorkerMemoryPressure::Medium,
        WorkerMemoryPressure::High => wire::WorkerMemoryPressure::High,
        WorkerMemoryPressure::Critical => wire::WorkerMemoryPressure::Critical,
    } as i32;
    let available_memory_bytes = i64::try_from(s.available_memory_bytes)
        .map_err(|_| Status::internal("stored available memory bytes"))?;
    let tenant_usage = s
        .tenant_usage
        .iter()
        .map(|t| {
            Ok(wire::WorkerTenantUsage {
                tenant_id: t.tenant_id.clone(),
                memory_bytes: i64::try_from(t.memory_bytes)
                    .map_err(|_| Status::internal("stored tenant memory bytes"))?,
                active_queries: t.active_queries,
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;
    Ok(wire::WorkerSoftTelemetry {
        memory_pressure: pressure,
        cpu_utilization: s.cpu_utilization,
        in_flight_task_count: s.in_flight_task_count,
        available_memory_bytes,
        cached_file_paths: s.cached_file_paths.clone(),
        tenant_usage,
        sample_sequence: s.sample_sequence,
    })
}

#[cfg(test)]
mod tests;
