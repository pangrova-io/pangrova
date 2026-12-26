//! Shared state-machine snapshot closure for the original Worker registry.
//! The sole snapshot owner supplies exact typed records from its selected or
//! inactive generation. No separate registry, wire, receipt key, or commit.
use meta_protocol::worker::{
    WorkerLeaseRecord, WorkerLifecycle, WorkerMember, WorkerRegistrationRecord,
    WorkerRegistryBudget, WorkerRetiredIdentity,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
};

fn invalid(s: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, s)
}
fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

/// Validate both exact static and renewed lease facts through the sole
/// canonical model. The physical caller obtains both from one pinned view.
pub fn require_member(
    registration: WorkerRegistrationRecord,
    lease: WorkerLeaseRecord,
) -> io::Result<WorkerMember> {
    WorkerMember::join_records(registration, lease).map_err(ioerr)
}

/// Original logical Worker high-water row remains present even if retired;
/// a tombstone cannot be converted to an absent row with a reused token.
pub fn require_retired_relationship(
    current: &WorkerMember,
    retired: &WorkerRetiredIdentity,
) -> io::Result<()> {
    if current.fence.identity.worker_id != retired.fence.identity.worker_id
        || current.revision < retired.retired_revision
    {
        return Err(invalid(
            "worker retired identity lacks current logical highwater row",
        ));
    }
    if current.fence.identity == retired.fence.identity {
        if current.fence != retired.fence || current.lifecycle != WorkerLifecycle::Retired {
            return Err(invalid(
                "retired exact identity overlaps a non-retired current worker",
            ));
        }
    } else if current.fence.generation <= retired.fence.generation
        || current.fence.token <= retired.fence.token
    {
        return Err(invalid(
            "current worker fence does not supersede historical retired identity",
        ));
    }
    Ok(())
}

#[derive(Debug)]
struct Occupancy {
    budget: WorkerRegistryBudget,
    members: u64,
    retired: u64,
    bytes: u64,
}
/// One bounded per-scope proof inside the full state-machine generation scan.
/// Current logical worker IDs are unique globally in the original owner
/// domain (worker_registry.worker_id PK), not just per scope prefix.
pub struct WorkerSnapshotProof {
    scopes: BTreeMap<Vec<u8>, Occupancy>,
    members: BTreeSet<String>,
    max_entries: usize,
    max_identity_bytes: usize,
    identity_entries: usize,
    identity_bytes: usize,
}
impl WorkerSnapshotProof {
    pub fn new(max_entries: usize, max_identity_bytes: usize) -> io::Result<Self> {
        if max_entries == 0 || max_identity_bytes == 0 {
            return Err(invalid("worker snapshot proof bounds"));
        }
        Ok(Self {
            scopes: BTreeMap::new(),
            members: BTreeSet::new(),
            max_entries,
            max_identity_bytes,
            identity_entries: 0,
            identity_bytes: 0,
        })
    }
    fn identity_budget(&mut self, bytes: usize) -> io::Result<()> {
        self.identity_entries = self
            .identity_entries
            .checked_add(1)
            .ok_or_else(|| invalid("worker proof identity count overflow"))?;
        self.identity_bytes = self
            .identity_bytes
            .checked_add(bytes)
            .ok_or_else(|| invalid("worker proof identity byte overflow"))?;
        if self.identity_entries > self.max_entries || self.identity_bytes > self.max_identity_bytes
        {
            return Err(invalid("worker snapshot proof capacity exhausted"));
        }
        Ok(())
    }
    pub fn budget(&mut self, scope: &[u8], budget: WorkerRegistryBudget) -> io::Result<()> {
        budget.validate().map_err(ioerr)?;
        self.identity_budget(scope.len())?;
        if self
            .scopes
            .insert(
                scope.to_vec(),
                Occupancy {
                    budget,
                    members: 0,
                    retired: 0,
                    bytes: 0,
                },
            )
            .is_some()
        {
            return Err(invalid("duplicate worker scope budget"));
        }
        Ok(())
    }
    fn add(&mut self, scope: &[u8], bytes: u64, member: bool, retired: bool) -> io::Result<()> {
        let v = self
            .scopes
            .get_mut(scope)
            .ok_or_else(|| invalid("worker record lacks exact scope budget"))?;
        if member {
            v.members = v
                .members
                .checked_add(1)
                .ok_or_else(|| invalid("worker member count overflow"))?
        }
        if retired {
            v.retired = v
                .retired
                .checked_add(1)
                .ok_or_else(|| invalid("worker retired count overflow"))?
        }
        v.bytes = v
            .bytes
            .checked_add(bytes)
            .ok_or_else(|| invalid("worker occupancy byte overflow"))?;
        if v.members > v.budget.max_members
            || v.retired > v.budget.max_retired_identities
            || v.bytes > v.budget.max_bytes
        {
            return Err(invalid(
                "worker snapshot scope occupancy exceeds committed budget",
            ));
        }
        Ok(())
    }
    pub fn registration(
        &mut self,
        scope: &[u8],
        member: &WorkerMember,
        bytes: u64,
    ) -> io::Result<()> {
        let id = &member.fence.identity.worker_id;
        self.identity_budget(id.len())?;
        if !self.members.insert(id.clone()) {
            return Err(invalid(
                "duplicate original logical worker id across scopes",
            ));
        }
        self.add(scope, bytes, true, false)
    }
    pub fn lease(&mut self, scope: &[u8], bytes: u64) -> io::Result<()> {
        self.add(scope, bytes, false, false)
    }
    pub fn retired(&mut self, scope: &[u8], bytes: u64) -> io::Result<()> {
        self.add(scope, bytes, false, true)
    }
    /// Exact current occupancy and conservative future admitted worker bound.
    /// Receipt capacity is accounted only by the shared receipt budget.
    pub fn finish(self) -> io::Result<(u64, u64)> {
        let mut future_records = 0u64;
        let mut future_bytes = 0u64;
        for (_, v) in self.scopes {
            if v.members != v.budget.used_members
                || v.retired != v.budget.used_retired_identities
                || v.bytes != v.budget.used_bytes
            {
                return Err(invalid(
                    "worker committed budget differs from exact physical records",
                ));
            }
            future_records = future_records
                .checked_add(
                    v.budget
                        .max_members
                        .checked_mul(2)
                        .and_then(|n| n.checked_add(v.budget.max_retired_identities))
                        .ok_or_else(|| invalid("worker committed record bound overflow"))?,
                )
                .ok_or_else(|| invalid("worker aggregate records overflow"))?;
            future_bytes = future_bytes
                .checked_add(v.budget.max_bytes)
                .ok_or_else(|| invalid("worker aggregate bytes overflow"))?;
        }
        Ok((future_records, future_bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::{
        command::InstantValue,
        worker::{WorkerFence, WorkerIdentity, WorkerRegistration},
    };
    fn member(generation: u64, token: i64, inc: &str, lifecycle: WorkerLifecycle) -> WorkerMember {
        let identity = WorkerIdentity {
            worker_id: "original-worker".into(),
            admission_domain_id: "00000000-0000-0000-0000-000000000001".into(),
            incarnation_id: inc.into(),
        };
        let registration = WorkerRegistration {
            identity: identity.clone(),
            host: "worker.test".into(),
            http_port: 1,
            transport_port: 2,
            protocol_version: 2,
            rack_id: None,
            data_locality: vec![],
            result_port: 3,
            capability_inventory: b"unit-only-not-production-inventory".to_vec(),
            copy_tls_port: 0,
            shuffle: None,
            cdc_ingest_supported: false,
            stage: None,
        };
        let time = |s| InstantValue {
            epoch_second: s,
            nano: 0,
        };
        WorkerMember {
            qualified_worker_pool_id: None,
            registration,
            fence: WorkerFence {
                identity,
                generation,
                token,
            },
            lifecycle,
            registered_at: time(1),
            expires_at: time(100),
            revision: 4,
            registration_revision: 3,
        }
    }
    fn budget(members: u64, retired: u64, bytes: u64) -> WorkerRegistryBudget {
        WorkerRegistryBudget {
            max_lease_millis: 1000,
            max_members: 4,
            max_retired_identities: 8,
            max_bytes: 4096,
            used_members: members,
            used_retired_identities: retired,
            used_bytes: bytes,
        }
    }
    const OLD: &str = "00000000-0000-0000-0000-000000000002";
    const NEW: &str = "00000000-0000-0000-0000-000000000003";
    #[test]
    fn exact_static_lease_and_retired_highwater() {
        let current = member(2, 2, NEW, WorkerLifecycle::Ready);
        let (registration, lease) = current.split_records().unwrap();
        assert_eq!(
            require_member(registration.clone(), lease.clone()).unwrap(),
            current
        );
        let mut wrong = lease;
        wrong.registration_record_sha256[0] ^= 1;
        assert!(require_member(registration, wrong).is_err());
        let retired = WorkerRetiredIdentity {
            fence: member(1, 1, OLD, WorkerLifecycle::Registered).fence,
            retired_revision: 3,
        };
        require_retired_relationship(&current, &retired).unwrap();
        assert!(
            require_retired_relationship(&member(1, 1, NEW, WorkerLifecycle::Ready), &retired)
                .is_err()
        );
        assert!(
            require_retired_relationship(&member(1, 2, NEW, WorkerLifecycle::Ready), &retired)
                .is_err()
        );
        assert!(
            require_retired_relationship(&member(1, 1, OLD, WorkerLifecycle::Ready), &retired)
                .is_err()
        );
        require_retired_relationship(&member(1, 1, OLD, WorkerLifecycle::Retired), &retired)
            .unwrap();
    }
    #[test]
    fn exact_worker_budget_counts_encoded_cells_and_future_bound() {
        let current = member(2, 2, NEW, WorkerLifecycle::Ready);
        let mut p = WorkerSnapshotProof::new(8, 1024).unwrap();
        p.budget(b"scope", budget(1, 1, 60)).unwrap();
        p.registration(b"scope", &current, 40).unwrap();
        p.lease(b"scope", 10).unwrap();
        p.retired(b"scope", 10).unwrap();
        assert_eq!(p.finish().unwrap(), (16, 4096));
        let mut p = WorkerSnapshotProof::new(8, 1024).unwrap();
        p.budget(b"scope", budget(1, 1, 61)).unwrap();
        p.registration(b"scope", &current, 40).unwrap();
        p.lease(b"scope", 10).unwrap();
        p.retired(b"scope", 10).unwrap();
        assert!(p.finish().is_err());
    }
    #[test]
    fn original_global_worker_id_and_scope_proof_bounds() {
        let current = member(2, 2, NEW, WorkerLifecycle::Ready);
        let mut p = WorkerSnapshotProof::new(8, 1024).unwrap();
        p.budget(b"a", budget(1, 0, 50)).unwrap();
        p.budget(b"b", budget(1, 0, 50)).unwrap();
        p.registration(b"a", &current, 40).unwrap();
        assert!(p.registration(b"b", &current, 40).is_err());
        let mut p = WorkerSnapshotProof::new(1, 32).unwrap();
        p.budget(b"a", budget(0, 0, 0)).unwrap();
        assert!(p.registration(b"a", &current, 1).is_err());
        let mut p = WorkerSnapshotProof::new(8, 1024).unwrap();
        assert!(p.lease(b"missing", 10).is_err());
    }
}
