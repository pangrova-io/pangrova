//! Typed provisioning of the two original co-located system registries.
//! No generic KV, arbitrary scope/route creation or local policy substitution.
use crate::{
    command::{framed, opaque, read_frame, InstantValue, MetaScopeRoute},
    coordinator::{CoordinatorRegistryBudget, COORDINATOR_REGISTRY_SCOPE, FEATURE_COORDINATOR},
    object::ObjectProvider,
    receipt::archive::{
        retention::{ArchiveAdmissionEvidence, ArchiveGenesis, FEATURE_ARCHIVE},
        transfer::ArchiveNamespace,
    },
    root::directory::{FEATURE_ROOT_DIRECTORY, ROOT_DIRECTORY_SCOPE},
    state::ReceiptBudget,
    storage::{decode, encode, CodecError, Cursor, Kind},
    watch::{WatchWatermark, FEATURE_WATCH_JOURNAL},
    worker::{WorkerRegistryBudget, FEATURE_WORKER_REGISTRY, WORKER_REGISTRY_SCOPE},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GroupScopeCapacity {
    pub max_records: u64,
    pub max_bytes: u64,
    pub reserved_records: u64,
    pub reserved_bytes: u64,
    pub reserved_hot_receipts: u64,
}
impl GroupScopeCapacity {
    pub fn validate(self) -> Result<(), CodecError> {
        if self.max_records == 0
            || self.max_bytes == 0
            || self.reserved_records > self.max_records
            || self.reserved_bytes > self.max_bytes
            || self.reserved_hot_receipts > crate::receipt::archive::snapshot::MAX_HOT_PROOF_ROWS
            || (self.reserved_records == 0) != (self.reserved_bytes == 0)
        {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub fn admit(
        self,
        records: u64,
        bytes: u64,
        hot_receipts: u64,
    ) -> Result<Option<Self>, CodecError> {
        self.validate()?;
        if records == 0 || bytes == 0 {
            return Err(CodecError::Bounds);
        }
        let next = Self {
            reserved_records: self
                .reserved_records
                .checked_add(records)
                .ok_or(CodecError::Bounds)?,
            reserved_bytes: self
                .reserved_bytes
                .checked_add(bytes)
                .ok_or(CodecError::Bounds)?,
            reserved_hot_receipts: self
                .reserved_hot_receipts
                .checked_add(hot_receipts)
                .ok_or(CodecError::Bounds)?,
            ..self
        };
        if next.reserved_records > next.max_records
            || next.reserved_bytes > next.max_bytes
            || next.reserved_hot_receipts > crate::receipt::archive::snapshot::MAX_HOT_PROOF_ROWS
        {
            return Ok(None);
        }
        Ok(Some(next))
    }
    pub fn encode(self, revision: u64) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        let mut p = Vec::new();
        for v in [
            self.max_records,
            self.max_bytes,
            self.reserved_records,
            self.reserved_bytes,
            self.reserved_hot_receipts,
        ] {
            p.extend(v.to_be_bytes())
        }
        encode(
            Kind::GroupScopeCapacity,
            revision,
            FEATURE_ROOT_DIRECTORY,
            &p,
            40,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, f, p) = decode(Kind::GroupScopeCapacity, bytes, FEATURE_ROOT_DIRECTORY, 40)?;
        if f != FEATURE_ROOT_DIRECTORY {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            max_records: c.u64()?,
            max_bytes: c.u64()?,
            reserved_records: c.u64()?,
            reserved_bytes: c.u64()?,
            reserved_hot_receipts: c.u64()?,
        };
        c.finish()?;
        if v.encode(rev)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
}
pub fn group_capacity_key(generation: u64) -> Result<Vec<u8>, CodecError> {
    let mut k = crate::state::generation_prefix(generation)?;
    k.extend([39, 1]);
    framed(&mut k, ROOT_DIRECTORY_SCOPE)?;
    Ok(k)
}
/// Single bounded in-flight physical-group recovery barrier. A newly
/// provisioned scope is not an ordinary route until its current group has
/// genuine all-voter recoverability under the expanded grant roster.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScopeRecoveryPending {
    pub route: MetaScopeRoute,
    pub created: crate::storage::PersistedLogId,
    pub membership: crate::storage::PersistedLogId,
    pub group_descriptor_sha256: [u8; 32],
}
impl ScopeRecoveryPending {
    pub const MAX_PAYLOAD_BYTES: usize = 3 * (2 + 128) + 24 + 24 + 24 + 32;
    pub fn validate(&self) -> Result<(), CodecError> {
        self.route.validate()?;
        if self.route.scope_id == ROOT_DIRECTORY_SCOPE
            || self.route.owner_epoch != 1
            || self.route.authority_epoch != 1
            || self.route.directory_revision != self.created.index
            || self.created.index == 0
            || !self.membership.at_or_before(self.created)
            || self.group_descriptor_sha256 == [0; 32]
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        let mut p = Vec::new();
        self.route.append(&mut p)?;
        self.created.append_payload(&mut p);
        self.membership.append_payload(&mut p);
        p.extend(self.group_descriptor_sha256);
        encode(
            Kind::ScopeRecoveryPending,
            self.created.index,
            FEATURE_ROOT_DIRECTORY,
            &p,
            Self::MAX_PAYLOAD_BYTES,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (rev, f, p) = decode(
            Kind::ScopeRecoveryPending,
            bytes,
            FEATURE_ROOT_DIRECTORY,
            Self::MAX_PAYLOAD_BYTES,
        )?;
        if f != FEATURE_ROOT_DIRECTORY {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let id = |c: &mut Cursor<'_>| -> Result<crate::storage::PersistedLogId, CodecError> {
            Ok(crate::storage::PersistedLogId {
                term: c.u64()?,
                node_id: c.u64()?,
                index: c.u64()?,
            })
        };
        let v = Self {
            route: MetaScopeRoute::read(&mut c)?,
            created: id(&mut c)?,
            membership: id(&mut c)?,
            group_descriptor_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
        };
        c.finish()?;
        if rev != v.created.index || v.encode()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn require_route(
        &self,
        current: &crate::root::directory::ScopeRoute,
        group: &crate::root::directory::GroupDescriptor,
        group_raw: &[u8],
        previous: crate::storage::PersistedLogId,
    ) -> Result<(), CodecError> {
        self.validate()?;
        if current.state != crate::root::directory::RouteState::Provisioning
            || current.binding()? != self.route
            || group.group_id != self.route.group_id
            || group.cluster_incarnation != self.route.cluster_incarnation
            || group.membership_log_id != self.membership
            || !self.created.at_or_before(previous)
            || <[u8; 32]>::from(Sha256::digest(group_raw)) != self.group_descriptor_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
pub fn scope_recovery_pending_key(generation: u64) -> Result<Vec<u8>, CodecError> {
    let mut k = crate::state::generation_prefix(generation)?;
    k.extend([42, 1]);
    framed(&mut k, ROOT_DIRECTORY_SCOPE)?;
    Ok(k)
}
#[derive(Clone, Debug)]
pub enum RegistryProvisionPolicy {
    Coordinator(CoordinatorRegistryBudget),
    Worker {
        budget: WorkerRegistryBudget,
        watch_events: u64,
    },
    ExecutionOwner {
        budget: crate::execution::owner::ExecutionOwnerBudget,
        journal_provider: crate::journal::provider::QueryJournalProviderPolicy,
    },
    SecuritySourcePublication(crate::source::policy::SourceScopePolicy),
    ShuffleCustody(crate::shuffle::budget::ShuffleBudget),
}
impl RegistryProvisionPolicy {
    pub fn scope_id(&self) -> &'static [u8] {
        match self {
            Self::Coordinator(_) => COORDINATOR_REGISTRY_SCOPE,
            Self::Worker { .. } => WORKER_REGISTRY_SCOPE,
            Self::ExecutionOwner { .. } => crate::root::directory::EXECUTION_OWNER_SCOPE,
            Self::ShuffleCustody(_) => crate::root::directory::SHUFFLE_CUSTODY_SCOPE,
            Self::SecuritySourcePublication(_) => {
                crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE
            }
        }
    }
    pub fn feature_set(&self) -> u64 {
        FEATURE_ROOT_DIRECTORY
            | FEATURE_ARCHIVE
            | crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
            | match self {
                Self::Coordinator(_) => FEATURE_COORDINATOR,
                Self::Worker { .. } => FEATURE_WORKER_REGISTRY | FEATURE_WATCH_JOURNAL,
                Self::ExecutionOwner { budget, .. } => {
                    crate::command::FEATURE_RENEW_OWNED
                        | FEATURE_COORDINATOR
                        | crate::journal::acceptance::FEATURE_QUERY_JOURNAL
                        | if budget.max_task_windows > 0 {
                            crate::task::window::FEATURE_TASK_WINDOW
                        } else {
                            0
                        }
                }
                Self::SecuritySourcePublication(_) => crate::source::publication::REQUIRED_FEATURES,
                Self::ShuffleCustody(_) => crate::shuffle::registration::REQUIRED_FEATURES,
            }
    }
    fn encode(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Coordinator(b) => {
                if b.members != 0 || b.retired != 0 || b.credentials != 0 || b.bytes != 0 {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                framed(p, &b.encode(0)?)?;
            }
            Self::Worker {
                budget,
                watch_events,
            } => {
                if budget.used_members != 0
                    || budget.used_retired_identities != 0
                    || budget.used_bytes != 0
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(2);
                framed(p, &budget.encode(0)?)?;
                WatchWatermark::initial(*watch_events)?;
                p.extend(watch_events.to_be_bytes());
            }
            Self::ExecutionOwner {
                budget: b,
                journal_provider,
            } => {
                if b.anchors != 0
                    || b.protections != 0
                    || b.windows != 0
                    || b.bytes != 0
                    || b.journal_records != 0
                    || b.journal_bytes != 0
                    || b.journal_reserved_bytes != 0
                    || b.task_windows != 0
                    || b.task_window_slots != 0
                    || b.task_window_credits != 0
                    || b.released_task_records != 0
                    || b.max_journal_event_bytes != journal_provider.maximum_event_bytes
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(3);
                framed(p, &b.encode(0)?)?;
                journal_provider.append(p)?;
            }
            Self::ShuffleCustody(b) => {
                b.validate()?;
                if b.records != 0 || b.bytes != 0 {
                    return Err(CodecError::Inconsistent);
                }
                p.push(5);
                p.extend(b.max_records.to_be_bytes());
                p.extend(b.max_bytes.to_be_bytes());
            }
            Self::SecuritySourcePublication(policy) => {
                p.push(4);
                policy.append(p)?;
            }
        }
        Ok(())
    }
    fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match c.u8()? {
            1 => {
                let (rev, b) = CoordinatorRegistryBudget::decode(&read_frame(c, 256)?)?;
                if rev != 0 {
                    return Err(CodecError::NonCanonical);
                }
                Ok(Self::Coordinator(b))
            }
            2 => {
                let (rev, budget) = WorkerRegistryBudget::decode(&read_frame(c, 256)?)?;
                if rev != 0 {
                    return Err(CodecError::NonCanonical);
                }
                Ok(Self::Worker {
                    budget,
                    watch_events: c.u64()?,
                })
            }
            3 => {
                let (rev, budget) =
                    crate::execution::owner::ExecutionOwnerBudget::decode(&read_frame(c, 256)?)?;
                if rev != 0 {
                    return Err(CodecError::NonCanonical);
                }
                let journal_provider =
                    crate::journal::provider::QueryJournalProviderPolicy::read(c)?;
                Ok(Self::ExecutionOwner {
                    budget,
                    journal_provider,
                })
            }
            4 => Ok(Self::SecuritySourcePublication(
                crate::source::policy::SourceScopePolicy::read(c)?,
            )),
            5 => Ok(Self::ShuffleCustody(crate::shuffle::budget::ShuffleBudget::new(
                c.u64()?,
                c.u64()?,
            )?)),
            _ => Err(CodecError::Kind),
        }
    }
}
/// A qualified provider, ten journal progress receipts, and ownership
/// acquisition, Coordinator work reserve, exit and retirement.
pub const MIN_EXECUTION_RECEIPTS: u64 = 11 + 4;

/// Provisioning and snapshot restore must accept the same receipt capacity.
pub fn require_execution_receipt_policy(budget: ReceiptBudget) -> Result<(), CodecError> {
    budget.validate()?;
    let journal_bytes = minimum_journal_receipt_bytes(budget)?;
    if budget.max_count < 11 || budget.max_bytes < journal_bytes {
        return Err(CodecError::Bounds);
    }
    let owner_bytes = crate::execution::owner::CoordinatorWork::lifecycle_receipt_bytes(
        budget.max_receipt_payload as usize,
    )?;
    if budget.max_count < MIN_EXECUTION_RECEIPTS
        || budget.max_bytes
            < journal_bytes
                .checked_add(owner_bytes)
                .ok_or(CodecError::Bounds)?
    {
        return Err(CodecError::Bounds);
    }
    Ok(())
}

fn minimum_journal_receipt_bytes(budget: ReceiptBudget) -> Result<u64, CodecError> {
    // Independent finite receipt capacity must be able to complete one
    // worst-size initial+terminal accepted workflow after qualification.
    let slot = crate::journal::command::QueryJournalReceipt::progress_storage_bytes(
        &"𐀀".repeat(128),
        budget.max_receipt_payload as usize,
    )?;
    let qualified = crate::journal::command::QueryJournalReceipt {
        operation_id: vec![1; 32],
        intent_sha256: [2; 32],
        absolute_deadline: InstantValue {
            epoch_second: 1,
            nano: 0,
        },
        applied_revision: 1,
        outcome: crate::journal::command::QueryJournalOutcome::Qualified {
            policy_sha256: [3; 32],
            acceptance_sha256: [4; 32],
        },
    };
    let qualified_bytes = crate::state::operation_receipt_storage_bytes(
        crate::root::directory::EXECUTION_OWNER_SCOPE,
        &crate::state::OperationReceipt::QueryJournal(qualified),
        budget.max_receipt_payload as usize,
    )?;
    slot.checked_mul(10)
        .and_then(|v| v.checked_add(qualified_bytes))
        .ok_or(CodecError::Bounds)
}

#[derive(Clone, Debug)]
pub struct RootScopeSpec {
    pub policy: RegistryProvisionPolicy,
    pub receipt_budget: ReceiptBudget,
    pub archive_namespace: ArchiveNamespace,
    pub min_hot_replay_millis: u64,
    pub min_archive_protection_millis: u64,
    pub max_object_bytes: u64,
    pub max_leaf_bytes: u32,
}
impl RootScopeSpec {
    pub fn commitment(&self) -> Result<[u8; 32], CodecError> {
        let mut p = b"PANGROVA-META-ORIGINAL-ROOT-SCOPE-POLICY-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(&p).into())
    }
    pub fn archive(
        &self,
        cluster: &[u8],
        clock: InstantValue,
    ) -> Result<ArchiveGenesis, CodecError> {
        ArchiveGenesis::new(
            cluster.to_vec(),
            self.policy.scope_id().to_vec(),
            self.archive_namespace.clone(),
            clock,
            self.min_hot_replay_millis,
            self.min_archive_protection_millis,
            self.max_object_bytes,
            self.max_leaf_bytes,
        )
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.policy.encode(p)?;
        if matches!(&self.policy, RegistryProvisionPolicy::Worker { .. }) {
            crate::worker::require_full_worker_receipt_policy(&self.receipt_budget)?;
        }
        if let RegistryProvisionPolicy::SecuritySourcePublication(policy) = &self.policy {
            if policy.frame_provider.provider == self.archive_namespace.provider
                && policy.frame_provider.scope_sha256 == self.archive_namespace.scope_sha256
            {
                let a = &policy.frame_provider.key_prefix;
                let b = &self.archive_namespace.key_prefix;
                if a == b || a.starts_with(&format!("{b}/")) || b.starts_with(&format!("{a}/")) {
                    return Err(CodecError::Inconsistent);
                }
            }
        }
        if let RegistryProvisionPolicy::ExecutionOwner {
            journal_provider, ..
        } = &self.policy
        {
            journal_provider.require_disjoint(
                self.archive_namespace.provider,
                &self.archive_namespace.key_prefix,
            )?;
            require_execution_receipt_policy(self.receipt_budget)?;
        }
        if self.receipt_budget.used_count != 0
            || self.receipt_budget.used_bytes != 0
            || self.receipt_budget.reserved_count != 0
            || self.receipt_budget.reserved_bytes != 0
            || self.receipt_budget.max_receipt_payload < 256
            || self.archive_namespace.scope_sha256 == [0; 32]
        {
            return Err(CodecError::Inconsistent);
        }
        self.archive(
            b"structure-only",
            InstantValue {
                epoch_second: 0,
                nano: 0,
            },
        )?
        .retention
        .limits(&self.receipt_budget)?;
        framed(p, &self.receipt_budget.encode(0)?)?;
        p.push(self.archive_namespace.provider as u8);
        p.extend(self.archive_namespace.scope_sha256);
        framed(p, self.archive_namespace.key_prefix.as_bytes())?;
        p.extend(self.min_hot_replay_millis.to_be_bytes());
        p.extend(self.min_archive_protection_millis.to_be_bytes());
        p.extend(self.max_object_bytes.to_be_bytes());
        p.extend(self.max_leaf_bytes.to_be_bytes());
        Ok(())
    }
    fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let policy = RegistryProvisionPolicy::read(c)?;
        let (rev, receipt_budget) = ReceiptBudget::decode(&read_frame(c, 256)?)?;
        if rev != 0 {
            return Err(CodecError::NonCanonical);
        }
        let archive_namespace = ArchiveNamespace {
            provider: ObjectProvider::read(c)?,
            scope_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            key_prefix: String::from_utf8(read_frame(c, 1024)?).map_err(|_| CodecError::Utf8)?,
        };
        let v = Self {
            policy,
            receipt_budget,
            archive_namespace,
            min_hot_replay_millis: c.u64()?,
            min_archive_protection_millis: c.u64()?,
            max_object_bytes: c.u64()?,
            max_leaf_bytes: c.u32()?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug)]
pub struct RootScopeIntent {
    pub operation_id: Vec<u8>,
    pub administrator_certificate: [u8; 32],
    pub administrator_revision: u64,
    pub absolute_deadline: InstantValue,
    pub spec: RootScopeSpec,
}
impl RootScopeIntent {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        opaque(&self.operation_id)?;
        self.absolute_deadline.validate()?;
        if self.administrator_certificate == [0; 32] || self.administrator_revision == 0 {
            return Err(CodecError::Bounds);
        }
        framed(p, &self.operation_id)?;
        p.extend(self.administrator_certificate);
        p.extend(self.administrator_revision.to_be_bytes());
        self.absolute_deadline.append(p);
        self.spec.append(p)
    }
    fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            operation_id: read_frame(c, 128)?,
            administrator_certificate: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            administrator_revision: c.u64()?,
            absolute_deadline: InstantValue::read(c)?,
            spec: RootScopeSpec::read(c)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        let mut p = b"PANGROVA-META-ROOT-REGISTRY-PROVISION-V1\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
}
/// Canonical inner body is strict and individually decoded, not opaque KV.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RootScopeCommand {
    pub canonical_intent: Vec<u8>,
    pub features: u64,
    pub route: MetaScopeRoute,
    pub intent_sha256: [u8; 32],
    pub observed_at: InstantValue,
    pub activation_version: u64,
    pub archive_evidence: Option<ArchiveAdmissionEvidence>,
}
impl RootScopeCommand {
    pub fn from_intent(
        intent: &RootScopeIntent,
        route: MetaScopeRoute,
        observed_at: InstantValue,
        activation_version: u64,
        archive_evidence: Option<ArchiveAdmissionEvidence>,
    ) -> Result<Self, CodecError> {
        let mut canonical_intent = Vec::new();
        intent.append(&mut canonical_intent)?;
        let c = Self {
            canonical_intent,
            features: intent.spec.policy.feature_set(),
            route,
            intent_sha256: intent.digest()?,
            observed_at,
            activation_version,
            archive_evidence,
        };
        c.intent()?;
        Ok(c)
    }
    pub fn intent(&self) -> Result<RootScopeIntent, CodecError> {
        let mut r = Cursor::new(&self.canonical_intent);
        let v = RootScopeIntent::read(&mut r)?;
        r.finish()?;
        let mut exact = Vec::new();
        v.append(&mut exact)?;
        self.route.validate()?;
        self.observed_at.validate()?;
        if exact != self.canonical_intent
            || self.route.scope_id != ROOT_DIRECTORY_SCOPE
            || self.features != v.spec.policy.feature_set()
            || self.activation_version == 0
            || self.observed_at.nano % 1000 != 0
            || self.observed_at >= v.absolute_deadline
            || v.digest()? != self.intent_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(v)
    }
    pub fn required_features(&self) -> u64 {
        self.features
    }
    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        self.intent()?;
        let mut p = Vec::new();
        self.route.append(&mut p)?;
        framed(&mut p, &self.canonical_intent)?;
        p.extend(self.intent_sha256);
        self.observed_at.append(&mut p);
        ArchiveAdmissionEvidence::append_optional(self.archive_evidence.as_ref(), &mut p, max)?;
        if p.len() > max {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode_payload(
        p: &[u8],
        activation: u64,
        features: u64,
        max: usize,
    ) -> Result<Self, CodecError> {
        if p.len() > max {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            features,
            route: MetaScopeRoute::read(&mut c)?,
            canonical_intent: read_frame(&mut c, 4096)?,
            intent_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            observed_at: InstantValue::read(&mut c)?,
            archive_evidence: ArchiveAdmissionEvidence::read_optional(&mut c, max)?,
            activation_version: activation,
        };
        c.finish()?;
        v.intent()?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RootScopeReceipt {
    pub operation_id: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub applied_revision: u64,
    pub absolute_deadline: InstantValue,
    pub created_route: MetaScopeRoute,
}
impl RootScopeReceipt {
    pub const MAX_PAYLOAD_BYTES: usize = 2 + 128 + 32 + 12 + 3 * (2 + 128) + 24;
    pub fn encode(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        opaque(&self.operation_id)?;
        self.absolute_deadline.validate()?;
        self.created_route.validate()?;
        if self.applied_revision == 0
            || self.intent_sha256 == [0; 32]
            || self.created_route.directory_revision != self.applied_revision
            || self.created_route.owner_epoch != 1
            || self.created_route.authority_epoch != 1
            || ![
                COORDINATOR_REGISTRY_SCOPE,
                WORKER_REGISTRY_SCOPE,
                crate::root::directory::EXECUTION_OWNER_SCOPE,
                crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
                crate::root::directory::SHUFFLE_CUSTODY_SCOPE,
            ]
            .contains(&self.created_route.scope_id.as_slice())
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = Vec::new();
        framed(&mut p, &self.operation_id)?;
        p.extend(self.intent_sha256);
        self.absolute_deadline.append(&mut p);
        self.created_route.append(&mut p)?;
        encode(
            Kind::RootScopeReceipt,
            self.applied_revision,
            FEATURE_ROOT_DIRECTORY,
            &p,
            max,
        )
    }
    pub fn decode(bytes: &[u8], max: usize) -> Result<Self, CodecError> {
        let (rev, f, p) = decode(Kind::RootScopeReceipt, bytes, FEATURE_ROOT_DIRECTORY, max)?;
        if f != FEATURE_ROOT_DIRECTORY {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            operation_id: read_frame(&mut c, 128)?,
            intent_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            applied_revision: rev,
            absolute_deadline: InstantValue::read(&mut c)?,
            created_route: MetaScopeRoute::read(&mut c)?,
        };
        c.finish()?;
        if v.encode(max)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn coordinator() -> CoordinatorRegistryBudget {
        CoordinatorRegistryBudget {
            max_lease_ms: 60000,
            max_members: 8,
            max_retired: 16,
            max_credentials: 24,
            max_bytes: 262144,
            members: 0,
            retired: 0,
            credentials: 0,
            bytes: 0,
        }
    }
    fn intent() -> RootScopeIntent {
        RootScopeIntent {
            operation_id: b"create-coordinator".to_vec(),
            administrator_certificate: [3; 32],
            administrator_revision: 4,
            absolute_deadline: InstantValue {
                epoch_second: 200,
                nano: 0,
            },
            spec: RootScopeSpec {
                policy: RegistryProvisionPolicy::Coordinator(coordinator()),
                receipt_budget: ReceiptBudget {
                    max_roster_anchors: 8,
                    max_receipt_payload: 4096,
                    max_count: 8,
                    max_bytes: 65536,
                    used_count: 0,
                    used_bytes: 0,
                    reserved_count: 0,
                    reserved_bytes: 0,
                },
                archive_namespace: ArchiveNamespace {
                    provider: ObjectProvider::S3,
                    scope_sha256: [4; 32],
                    key_prefix: "registry/archive".into(),
                },
                min_hot_replay_millis: 1000,
                min_archive_protection_millis: 60000,
                max_object_bytes: 1024 * 1024,
                max_leaf_bytes: 8192,
            },
        }
    }
    fn route() -> MetaScopeRoute {
        MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"root".to_vec(),
            scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 1,
        }
    }
    #[test]
    fn execution_policy_covers_journal_and_complete_local_work_lifecycle() {
        let mut budget = intent().spec.receipt_budget;
        let journal = minimum_journal_receipt_bytes(budget).unwrap();
        let owner = crate::execution::owner::CoordinatorWork::lifecycle_receipt_bytes(
            budget.max_receipt_payload as usize,
        )
        .unwrap();
        budget.max_count = MIN_EXECUTION_RECEIPTS;
        budget.max_bytes = journal + owner;
        require_execution_receipt_policy(budget).unwrap();
        for count in [10, 11, MIN_EXECUTION_RECEIPTS - 1] {
            assert_eq!(
                require_execution_receipt_policy(ReceiptBudget {
                    max_count: count,
                    ..budget
                }),
                Err(CodecError::Bounds)
            );
        }
        for bytes in [journal - 1, journal, budget.max_bytes - 1] {
            assert_eq!(
                require_execution_receipt_policy(ReceiptBudget {
                    max_bytes: bytes,
                    ..budget
                }),
                Err(CodecError::Bounds)
            );
        }
        assert_eq!(
            require_execution_receipt_policy(ReceiptBudget {
                max_receipt_payload: 1024,
                ..budget
            }),
            Err(CodecError::Bounds)
        );
    }

    #[test]
    fn group_capacity_is_committed_and_never_overcommits() {
        let start = GroupScopeCapacity {
            max_records: 200,
            max_bytes: 20000,
            reserved_records: 20,
            reserved_bytes: 1000,
            reserved_hot_receipts: 1,
        };
        let next = start.admit(180, 19000, 1).unwrap().unwrap();
        assert_eq!(
            GroupScopeCapacity::decode(&next.encode(5).unwrap()).unwrap(),
            (5, next)
        );
        assert_eq!(next.admit(1, 1, 0).unwrap(), None);
        assert_eq!(
            start
                .admit(1, 1, crate::receipt::archive::snapshot::MAX_HOT_PROOF_ROWS)
                .unwrap(),
            None
        );
        assert!(start.admit(0, 1, 1).is_err());
    }
    #[test]
    fn registry_provision_strict_scope_features_and_exact_intent() {
        let i = intent();
        let now = InstantValue {
            epoch_second: 100,
            nano: 0,
        };
        let c = RootScopeCommand::from_intent(&i, route(), now, 1, None).unwrap();
        let payload = c.encode_payload(65536).unwrap();
        assert_eq!(
            RootScopeCommand::decode_payload(&payload, 1, c.features, 65536).unwrap(),
            c
        );
        assert!(
            RootScopeCommand::decode_payload(&payload, 1, FEATURE_ROOT_DIRECTORY, 65536).is_err()
        );
        let mut invalid = c.clone();
        invalid.route.scope_id = b"foreign".to_vec();
        assert!(invalid.intent().is_err());
        let mut invalid = c.clone();
        invalid.observed_at = i.absolute_deadline;
        assert!(invalid.intent().is_err());
        let mut invalid = c.clone();
        invalid.intent_sha256[0] ^= 1;
        assert!(invalid.intent().is_err());
        let mut occupied = i.clone();
        if let RegistryProvisionPolicy::Coordinator(b) = &mut occupied.spec.policy {
            b.members = 1;
            b.credentials = 1;
            b.bytes = 1;
        }
        assert!(occupied.digest().is_err());
    }
    #[test]
    fn pending_recovery_is_exact_and_never_ordinary() {
        use crate::{
            root::directory::{CoverageRange, RouteState, ScopeRoute},
            storage::PersistedLogId,
        };
        let mut created = route();
        created.scope_id = WORKER_REGISTRY_SCOPE.to_vec();
        created.directory_revision = 12;
        let pending = ScopeRecoveryPending {
            route: created.clone(),
            created: PersistedLogId {
                term: 2,
                node_id: 1,
                index: 12,
            },
            membership: PersistedLogId {
                term: 1,
                node_id: 1,
                index: 1,
            },
            group_descriptor_sha256: [5; 32],
        };
        let raw = pending.encode().unwrap();
        assert_eq!(ScopeRecoveryPending::decode(&raw).unwrap(), pending);
        let mut directory = ScopeRoute {
            cluster_incarnation: created.cluster_incarnation.clone(),
            stable_scope_id: created.scope_id.clone(),
            parent_id: None,
            coverage: CoverageRange::SingletonSystem,
            home_group_id: created.group_id.clone(),
            owner_epoch: 1,
            directory_revision: 12,
            authority_epoch: 1,
            state: RouteState::Provisioning,
            transfer_id: None,
        };
        let raw = directory.encode().unwrap();
        assert_eq!(ScopeRoute::decode(&raw).unwrap(), directory);
        assert!(!directory.permits_ordinary(&created).unwrap());
        directory.transfer_id = Some(b"invalid-transfer".to_vec());
        assert!(directory.validate().is_err());
        let mut bad = pending;
        bad.membership = PersistedLogId {
            term: 2,
            node_id: 9,
            index: 12,
        };
        assert!(bad.encode().is_err());
    }
    #[test]
    fn root_scope_receipt_binds_exact_registry_revision() {
        let mut created = route();
        created.scope_id = COORDINATOR_REGISTRY_SCOPE.to_vec();
        created.directory_revision = 12;
        let r = RootScopeReceipt {
            operation_id: b"create-coordinator".to_vec(),
            intent_sha256: [5; 32],
            applied_revision: 12,
            absolute_deadline: InstantValue {
                epoch_second: 200,
                nano: 0,
            },
            created_route: created,
        };
        let bytes = r.encode(4096).unwrap();
        assert_eq!(RootScopeReceipt::decode(&bytes, 4096).unwrap(), r);
        let mut bad = r.clone();
        bad.created_route.scope_id = ROOT_DIRECTORY_SCOPE.to_vec();
        assert!(bad.encode(4096).is_err());
        let mut bad = r;
        bad.created_route.directory_revision = 11;
        assert!(bad.encode(4096).is_err());
    }
}
