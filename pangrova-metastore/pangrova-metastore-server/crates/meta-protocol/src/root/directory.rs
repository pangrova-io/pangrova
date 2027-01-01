//! V17 root directory: typed placement and exact scope-transfer state.
//! No physical provider I/O, network redirect trust or second write authority.
//! Proof objects below must be constructed by actual authenticated quorum/
//! storage verifiers before proposing the corresponding directory command.
use crate::command::canonical_uuid;
use crate::command::{framed, opaque, read_frame, read_text, text, InstantValue, MetaScopeRoute};
use crate::state::GroupPlacementIdentity;
use crate::storage::{decode, encode, CodecError, Cursor, Kind, PersistedLogId};
use crate::worker::WorkerIdentity;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
pub const DATASET_CUSTODY_SCOPE: &[u8] = b"system/object-version-custody/v1";
pub const SECURITY_SOURCE_PUBLICATION_SCOPE: &[u8] = b"system/security-source-publication/v1";
pub const SHUFFLE_CUSTODY_SCOPE: &[u8] = b"system/shuffle-custody/v1";
pub const EXECUTION_OWNER_SCOPE: &[u8] = b"system/execution-owner/v1";
pub const ROOT_DIRECTORY_SCOPE: &[u8] = b"system/root-directory/v1";
const DIRECTORY_INTENT: &[u8] = b"PANGROVA-META-DIRECTORY-INTENT-V1\0";
fn digest(kind: &[u8], body: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(DIRECTORY_INTENT);
    h.update(kind);
    h.update([0]);
    h.update(body);
    h.finalize().into()
}
fn nonzero(v: &[u8; 32]) -> Result<(), CodecError> {
    if *v == [0; 32] {
        Err(CodecError::Bounds)
    } else {
        Ok(())
    }
}
fn exact_id(id: &[u8]) -> Result<(), CodecError> {
    opaque(id)
}
fn put_u64(p: &mut Vec<u8>, v: u64) {
    p.extend(v.to_be_bytes())
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplicaNode {
    pub placement: GroupPlacementIdentity,
    pub voter: bool,
    pub failure_domain: String,
    pub peer_endpoint: String,
    pub peer_certificate_sha256: [u8; 32],
    pub process_incarnation: Vec<u8>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GroupDescriptor {
    pub cluster_incarnation: Vec<u8>,
    pub group_id: Vec<u8>,
    pub replica_nodes: Vec<ReplicaNode>,
    pub voter_configs: Vec<Vec<u64>>,
    pub membership_log_id: PersistedLogId,
    pub minimum_distinct_voter_domains: u8,
    pub capability_set: u64,
}
impl GroupDescriptor {
    /// Exact current original applied membership, including advanced LogId,
    /// ordered stable/joint configurations and all voter/learner endpoints.
    pub fn require_current_membership(
        &self,
        actual: &crate::storage::PersistedStoredMembership,
        previous: PersistedLogId,
    ) -> Result<(), CodecError> {
        self.validate()?;
        if !self.membership_log_id.at_or_before(previous)
            || actual.log_id != Some(self.membership_log_id)
            || actual.membership.configs != self.voter_configs
            || actual.membership.nodes
                != self
                    .replica_nodes
                    .iter()
                    .map(|node| (node.placement.node_id, node.peer_endpoint.clone()))
                    .collect::<Vec<_>>()
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }

    /// Exact stable or joint qualified placement. Actual membership changes
    /// remain committed by OpenRaft, never inferred from a directory codec.
    pub fn validate(&self) -> Result<(), CodecError> {
        exact_id(&self.cluster_incarnation)?;
        exact_id(&self.group_id)?;
        crate::managed::format::require_source_feature_pair(self.capability_set)?;
        if self.replica_nodes.is_empty() || self.replica_nodes.len() > 32 {
            return Err(CodecError::Bounds);
        }
        let mut last = None;
        let mut certs = BTreeSet::new();
        let mut endpoints = BTreeSet::new();
        let mut voters = BTreeSet::new();
        for node in &self.replica_nodes {
            let id = node.placement.node_id;
            if last.is_some_and(|n| n >= id)
                || node.placement.cluster_incarnation != self.cluster_incarnation
                || node.placement.group_id != self.group_id
            {
                return Err(CodecError::Inconsistent);
            }
            node.placement.encode()?;
            exact_id(&node.process_incarnation)?;
            text(&node.peer_endpoint)?;
            text(&node.failure_domain)?;
            nonzero(&node.peer_certificate_sha256)?;
            if !certs.insert(node.peer_certificate_sha256) || !endpoints.insert(&node.peer_endpoint)
            {
                return Err(CodecError::Inconsistent);
            }
            if node.voter {
                voters.insert(id);
            }
            last = Some(id);
        }
        if !(1..=2).contains(&self.voter_configs.len())
            || self.minimum_distinct_voter_domains == 0
            || self.voter_configs.len() == 2 && self.voter_configs[0] == self.voter_configs[1]
        {
            return Err(CodecError::Inconsistent);
        }
        let mut union = BTreeSet::new();
        for config in &self.voter_configs {
            if ![1usize, 3, 5].contains(&config.len())
                || config.windows(2).any(|w| w[0] >= w[1])
                || usize::from(self.minimum_distinct_voter_domains) > config.len()
            {
                return Err(CodecError::Inconsistent);
            }
            let mut domains = BTreeSet::new();
            for id in config {
                let node = self
                    .replica_nodes
                    .iter()
                    .find(|n| n.placement.node_id == *id)
                    .ok_or(CodecError::Inconsistent)?;
                if !node.voter {
                    return Err(CodecError::Inconsistent);
                }
                domains.insert(&node.failure_domain);
                union.insert(*id);
            }
            if domains.len() < usize::from(self.minimum_distinct_voter_domains) {
                return Err(CodecError::Inconsistent);
            }
        }
        if union != voters {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum CoverageRange {
    SingletonSystem,
    Bounded { lower: Vec<u8>, upper: Vec<u8> },
    OpenEnded { lower: Vec<u8> },
}
impl CoverageRange {
    fn validate(&self) -> Result<(), CodecError> {
        match self {
            Self::SingletonSystem => Ok(()),
            Self::Bounded { lower, upper } => {
                if lower.len() > 128 || upper.is_empty() || upper.len() > 128 || lower >= upper {
                    return Err(CodecError::Bounds);
                }
                Ok(())
            }
            Self::OpenEnded { lower } => {
                if lower.len() > 128 {
                    return Err(CodecError::Bounds);
                }
                Ok(())
            }
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RouteState {
    Active,
    Prepared,
    Copying,
    CaughtUp,
    Frozen,
    Installed,
    Switched,
    Provisioning,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ScopeRoute {
    pub cluster_incarnation: Vec<u8>,
    pub stable_scope_id: Vec<u8>,
    pub parent_id: Option<Vec<u8>>,
    pub coverage: CoverageRange,
    pub home_group_id: Vec<u8>,
    pub owner_epoch: u64,
    pub directory_revision: u64,
    pub authority_epoch: u64,
    pub state: RouteState,
    pub transfer_id: Option<Vec<u8>>,
}
impl ScopeRoute {
    pub fn validate(&self) -> Result<(), CodecError> {
        exact_id(&self.cluster_incarnation)?;
        exact_id(&self.stable_scope_id)?;
        exact_id(&self.home_group_id)?;
        self.coverage.validate()?;
        if self.owner_epoch == 0 || self.directory_revision == 0 || self.authority_epoch == 0 {
            return Err(CodecError::Bounds);
        }
        if let Some(p) = &self.parent_id {
            exact_id(p)?;
            if p == &self.stable_scope_id {
                return Err(CodecError::Inconsistent);
            }
        }
        if let Some(t) = &self.transfer_id {
            exact_id(t)?;
        }
        if !matches!(self.state, RouteState::Active | RouteState::Provisioning)
            && self.transfer_id.is_none()
        {
            return Err(CodecError::Inconsistent);
        }
        if self.state == RouteState::Provisioning
            && (self.transfer_id.is_some()
                || self.parent_id.is_some()
                || self.owner_epoch != 1
                || self.authority_epoch != 1
                || self.stable_scope_id == ROOT_DIRECTORY_SCOPE
                || self.coverage != CoverageRange::SingletonSystem)
        {
            return Err(CodecError::Inconsistent);
        }
        if [
            crate::worker::WORKER_REGISTRY_SCOPE,
            crate::coordinator::COORDINATOR_REGISTRY_SCOPE,
            ROOT_DIRECTORY_SCOPE,
            DATASET_CUSTODY_SCOPE,
            SECURITY_SOURCE_PUBLICATION_SCOPE,
            EXECUTION_OWNER_SCOPE,
            SHUFFLE_CUSTODY_SCOPE,
        ]
        .contains(&self.stable_scope_id.as_slice())
            && self.coverage != CoverageRange::SingletonSystem
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn binding(&self) -> Result<MetaScopeRoute, CodecError> {
        self.validate()?;
        Ok(MetaScopeRoute {
            cluster_incarnation: self.cluster_incarnation.clone(),
            group_id: self.home_group_id.clone(),
            scope_id: self.stable_scope_id.clone(),
            owner_epoch: self.owner_epoch,
            directory_revision: self.directory_revision,
            authority_epoch: self.authority_epoch,
        })
    }
    /// The old source remains the sole ordinary writer during capture/copy.
    /// A SWITCHED route is deliberately unavailable until target activation.
    pub fn permits_ordinary(&self, request: &MetaScopeRoute) -> Result<bool, CodecError> {
        Ok(matches!(
            self.state,
            RouteState::Active | RouteState::Prepared | RouteState::Copying | RouteState::CaughtUp
        ) && &self.binding()? == request)
    }
}
/// Full actual advanced LogId and exact immutable record hash. This struct
/// alone proves no quorum; only trusted verifier may admit it to commands.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedCommitWitness {
    pub cluster_incarnation: Vec<u8>,
    pub group_id: Vec<u8>,
    pub membership_log_id: PersistedLogId,
    pub log_id: PersistedLogId,
    pub record_digest: [u8; 32],
}
impl VerifiedCommitWitness {
    fn verify(&self, descriptor: &GroupDescriptor, record: [u8; 32]) -> Result<(), CodecError> {
        descriptor.validate()?;
        nonzero(&self.record_digest)?;
        if self.cluster_incarnation != descriptor.cluster_incarnation
            || self.group_id != descriptor.group_id
            || self.membership_log_id != descriptor.membership_log_id
            || !self.membership_log_id.at_or_before(self.log_id)
            || self.record_digest != record
            || self.log_id.index == 0
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotWitness {
    pub base_revision: u64,
    pub base_sequence: u64,
    pub manifest_digest: [u8; 32],
    pub semantic_digest: [u8; 32],
    pub commit: VerifiedCommitWitness,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeltaWitness {
    pub previous_sequence: u64,
    pub last_sequence: u64,
    pub source_revision: u64,
    pub semantic_digest: [u8; 32],
    pub transaction_group_digest: [u8; 32],
    pub commit: VerifiedCommitWitness,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FreezeWitness {
    pub final_revision: u64,
    pub previous_sequence: u64,
    pub final_sequence: u64,
    pub tail_transaction_group_digest: Option<[u8; 32]>,
    pub semantic_digest: [u8; 32],
    pub original_safety_digest: [u8; 32],
    pub commit: VerifiedCommitWitness,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstallWitness {
    pub source_final_revision: u64,
    pub source_final_sequence: u64,
    pub semantic_digest: [u8; 32],
    pub commit: VerifiedCommitWitness,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ActivationWitness {
    pub switched_directory_revision: u64,
    pub installed_record_digest: [u8; 32],
    pub commit: VerifiedCommitWitness,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetentionWitness {
    pub archive_and_history_digest: [u8; 32],
    pub resolved_unknown_and_hold_digest: [u8; 32],
    pub commit: VerifiedCommitWitness,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransferStatus {
    Prepared,
    Copying,
    CaughtUp,
    Frozen,
    Installed,
    Switched,
    Active,
    Retired,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Transfer {
    pub transfer_id: Vec<u8>,
    pub scope_id: Vec<u8>,
    pub cluster_incarnation: Vec<u8>,
    pub old_group: Vec<u8>,
    pub new_group: Vec<u8>,
    pub old_epoch: u64,
    pub new_epoch: u64,
    pub authority_epoch: u64,
    pub prepare_directory_revision: u64,
    pub required_capabilities: u64,
    pub scope_graph_digest: [u8; 32],
    pub status: TransferStatus,
    pub snapshot: Option<SnapshotWitness>,
    pub delta: Option<DeltaWitness>,
    pub freeze: Option<FreezeWitness>,
    pub install: Option<InstallWitness>,
    pub activation: Option<ActivationWitness>,
    pub retirement: Option<RetentionWitness>,
}
impl Transfer {
    fn frame(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        for id in [
            &self.transfer_id,
            &self.scope_id,
            &self.cluster_incarnation,
            &self.old_group,
            &self.new_group,
        ] {
            exact_id(id)?;
            framed(&mut p, id)?;
        }
        if self.old_group == self.new_group
            || self.old_epoch == 0
            || self.authority_epoch == 0
            || self.prepare_directory_revision == 0
            || self.old_epoch.checked_add(1) != Some(self.new_epoch)
        {
            return Err(CodecError::Inconsistent);
        }
        nonzero(&self.scope_graph_digest)?;
        put_u64(&mut p, self.old_epoch);
        put_u64(&mut p, self.new_epoch);
        put_u64(&mut p, self.authority_epoch);
        put_u64(&mut p, self.prepare_directory_revision);
        put_u64(&mut p, self.required_capabilities);
        p.extend(self.scope_graph_digest);
        Ok(p)
    }
    pub fn require_current_route(&self, r: &ScopeRoute) -> Result<(), CodecError> {
        let (state, group, epoch) = match self.status {
            TransferStatus::Prepared => (RouteState::Prepared, &self.old_group, self.old_epoch),
            TransferStatus::Copying => (RouteState::Copying, &self.old_group, self.old_epoch),
            TransferStatus::CaughtUp => (RouteState::CaughtUp, &self.old_group, self.old_epoch),
            TransferStatus::Frozen => (RouteState::Frozen, &self.old_group, self.old_epoch),
            TransferStatus::Installed => (RouteState::Installed, &self.old_group, self.old_epoch),
            TransferStatus::Switched => (RouteState::Switched, &self.new_group, self.new_epoch),
            TransferStatus::Active | TransferStatus::Retired => {
                (RouteState::Active, &self.new_group, self.new_epoch)
            }
        };
        if r.state != state
            || &r.home_group_id != group
            || r.owner_epoch != epoch
            || r.authority_epoch != self.authority_epoch
            || r.directory_revision < self.prepare_directory_revision
            || r.transfer_id.as_ref() != Some(&self.transfer_id)
            || r.stable_scope_id != self.scope_id
            || r.cluster_incarnation != self.cluster_incarnation
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn proof_digest(&self, kind: &[u8], fields: &[u8]) -> Result<[u8; 32], CodecError> {
        let mut p = self.frame()?;
        p.extend(fields);
        Ok(digest(kind, &p))
    }
    fn require_groups(
        &self,
        source: &GroupDescriptor,
        target: &GroupDescriptor,
    ) -> Result<(), CodecError> {
        source.validate()?;
        target.validate()?;
        if source.cluster_incarnation != self.cluster_incarnation
            || target.cluster_incarnation != self.cluster_incarnation
            || source.group_id != self.old_group
            || target.group_id != self.new_group
            || target.capability_set & self.required_capabilities != self.required_capabilities
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DirectoryAction {
    Prepare {
        transfer_id: Vec<u8>,
        target_group: Vec<u8>,
        scope_graph_digest: [u8; 32],
        required_capabilities: u64,
    },
    Copy(SnapshotWitness),
    CatchUp(DeltaWitness),
    Freeze(FreezeWitness),
    Install(InstallWitness),
    Switch,
    Activate(ActivationWitness),
    Retire(RetentionWitness),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DirectoryPlan {
    pub route: ScopeRoute,
    pub transfer: Transfer,
}
fn same_group_after(previous: PersistedLogId, next: PersistedLogId) -> bool {
    next.index > previous.index && previous.at_or_before(next)
}
fn fields_snapshot(w: &SnapshotWitness) -> Vec<u8> {
    let mut p = Vec::new();
    put_u64(&mut p, w.base_revision);
    put_u64(&mut p, w.base_sequence);
    p.extend(w.manifest_digest);
    p.extend(w.semantic_digest);
    p
}
fn fields_delta(w: &DeltaWitness) -> Vec<u8> {
    let mut p = Vec::new();
    put_u64(&mut p, w.previous_sequence);
    put_u64(&mut p, w.last_sequence);
    put_u64(&mut p, w.source_revision);
    p.extend(w.semantic_digest);
    p.extend(w.transaction_group_digest);
    p
}
fn fields_freeze(w: &FreezeWitness) -> Vec<u8> {
    let mut p = Vec::new();
    put_u64(&mut p, w.final_revision);
    put_u64(&mut p, w.previous_sequence);
    put_u64(&mut p, w.final_sequence);
    if let Some(tail) = w.tail_transaction_group_digest {
        p.push(1);
        p.extend(tail)
    } else {
        p.push(0)
    }
    p.extend(w.semantic_digest);
    p.extend(w.original_safety_digest);
    p
}
fn fields_install(w: &InstallWitness) -> Vec<u8> {
    let mut p = Vec::new();
    put_u64(&mut p, w.source_final_revision);
    put_u64(&mut p, w.source_final_sequence);
    p.extend(w.semantic_digest);
    p
}
fn fields_activation(w: &ActivationWitness) -> Vec<u8> {
    let mut p = Vec::new();
    put_u64(&mut p, w.switched_directory_revision);
    p.extend(w.installed_record_digest);
    p
}
fn fields_retire(w: &RetentionWitness) -> Vec<u8> {
    let mut p = Vec::new();
    p.extend(w.archive_and_history_digest);
    p.extend(w.resolved_unknown_and_hold_digest);
    p
}
/// Root directory CAS plan; caller supplies exact current typed objects and
/// actual authenticated proofs from their original group owners. Commit
/// route+transfer+receipt in the one root state machine, never separate.
pub fn plan_directory(
    current: &ScopeRoute,
    existing: Option<&Transfer>,
    expected: &MetaScopeRoute,
    source: &GroupDescriptor,
    target: &GroupDescriptor,
    action: &DirectoryAction,
    next_directory_revision: u64,
) -> Result<DirectoryPlan, CodecError> {
    current.validate()?;
    if &current.binding()? != expected || next_directory_revision <= current.directory_revision {
        return Err(CodecError::Inconsistent);
    }
    let mut route = current.clone();
    let mut t = if let DirectoryAction::Prepare {
        transfer_id,
        target_group,
        scope_graph_digest,
        required_capabilities,
    } = action
    {
        if current.state != RouteState::Active
            || existing.is_some_and(|t| {
                t.status != TransferStatus::Retired
                    || t.transfer_id == *transfer_id
                    || t.require_current_route(current).is_err()
            })
            || target_group != &target.group_id
            || source.group_id != current.home_group_id
        {
            return Err(CodecError::Inconsistent);
        }
        let transfer = Transfer {
            transfer_id: transfer_id.clone(),
            scope_id: current.stable_scope_id.clone(),
            cluster_incarnation: current.cluster_incarnation.clone(),
            old_group: source.group_id.clone(),
            new_group: target_group.clone(),
            old_epoch: current.owner_epoch,
            new_epoch: current
                .owner_epoch
                .checked_add(1)
                .ok_or(CodecError::Bounds)?,
            authority_epoch: current.authority_epoch,
            prepare_directory_revision: next_directory_revision,
            required_capabilities: *required_capabilities,
            scope_graph_digest: *scope_graph_digest,
            status: TransferStatus::Prepared,
            snapshot: None,
            delta: None,
            freeze: None,
            install: None,
            activation: None,
            retirement: None,
        };
        transfer.frame()?;
        transfer.require_groups(source, target)?;
        route.transfer_id = Some(transfer_id.clone());
        route.state = RouteState::Prepared;
        route.directory_revision = next_directory_revision;
        route.validate()?;
        return Ok(DirectoryPlan { route, transfer });
    } else {
        existing.cloned().ok_or(CodecError::Inconsistent)?
    };
    t.frame()?;
    t.require_groups(source, target)?;
    t.require_current_route(current)?;
    match action {
        DirectoryAction::Prepare { .. } => return Err(CodecError::Inconsistent),
        DirectoryAction::Copy(w) => {
            if t.status != TransferStatus::Prepared
                || w.base_revision == 0
                || w.commit.log_id.index != w.base_revision
            {
                return Err(CodecError::Inconsistent);
            }
            nonzero(&w.manifest_digest)?;
            nonzero(&w.semantic_digest)?;
            w.commit
                .verify(source, t.proof_digest(b"snapshot", &fields_snapshot(w))?)?;
            t.snapshot = Some(w.clone());
            t.status = TransferStatus::Copying;
            route.state = RouteState::Copying;
        }
        DirectoryAction::CatchUp(w) => {
            if !matches!(t.status, TransferStatus::Copying | TransferStatus::CaughtUp) {
                return Err(CodecError::Inconsistent);
            }
            let s = t.snapshot.as_ref().ok_or(CodecError::Inconsistent)?;
            let prior = t
                .delta
                .as_ref()
                .map_or(s.base_sequence, |d| d.last_sequence);
            let prior_rev = t
                .delta
                .as_ref()
                .map_or(s.base_revision, |d| d.source_revision);
            let prior_log = t
                .delta
                .as_ref()
                .map_or(s.commit.log_id, |d| d.commit.log_id);
            if !same_group_after(prior_log, w.commit.log_id)
                || w.previous_sequence != prior
                || w.last_sequence <= prior
                || w.source_revision <= prior_rev
                || w.commit.log_id.index != w.source_revision
            {
                return Err(CodecError::Inconsistent);
            }
            nonzero(&w.semantic_digest)?;
            nonzero(&w.transaction_group_digest)?;
            w.commit
                .verify(source, t.proof_digest(b"delta", &fields_delta(w))?)?;
            t.delta = Some(w.clone());
            t.status = TransferStatus::CaughtUp;
            route.state = RouteState::CaughtUp;
        }
        DirectoryAction::Freeze(w) => {
            if !matches!(t.status, TransferStatus::Copying | TransferStatus::CaughtUp) {
                return Err(CodecError::Inconsistent);
            }
            let s = t.snapshot.as_ref().ok_or(CodecError::Inconsistent)?;
            let prior = t
                .delta
                .as_ref()
                .map_or(s.base_sequence, |d| d.last_sequence);
            let prior_rev = t
                .delta
                .as_ref()
                .map_or(s.base_revision, |d| d.source_revision);
            let prior_log = t
                .delta
                .as_ref()
                .map_or(s.commit.log_id, |d| d.commit.log_id);
            if !same_group_after(prior_log, w.commit.log_id)
                || w.previous_sequence != prior
                || w.final_sequence < prior
                || w.final_revision <= prior_rev
                || w.commit.log_id.index != w.final_revision
                || (w.final_sequence > prior) != w.tail_transaction_group_digest.is_some()
            {
                return Err(CodecError::Inconsistent);
            }
            nonzero(&w.semantic_digest)?;
            nonzero(&w.original_safety_digest)?;
            if let Some(tail) = &w.tail_transaction_group_digest {
                nonzero(tail)?;
            }
            w.commit
                .verify(source, t.proof_digest(b"freeze", &fields_freeze(w))?)?;
            t.freeze = Some(w.clone());
            t.status = TransferStatus::Frozen;
            route.state = RouteState::Frozen;
        }
        DirectoryAction::Install(w) => {
            if t.status != TransferStatus::Frozen {
                return Err(CodecError::Inconsistent);
            }
            let f = t.freeze.as_ref().ok_or(CodecError::Inconsistent)?;
            if w.source_final_revision != f.final_revision
                || w.source_final_sequence != f.final_sequence
                || w.semantic_digest != f.semantic_digest
            {
                return Err(CodecError::Inconsistent);
            }
            w.commit
                .verify(target, t.proof_digest(b"install", &fields_install(w))?)?;
            t.install = Some(w.clone());
            t.status = TransferStatus::Installed;
            route.state = RouteState::Installed;
        }
        DirectoryAction::Switch => {
            if t.status != TransferStatus::Installed
                || t.freeze.is_none()
                || t.install.is_none()
                || current.home_group_id != t.old_group
                || current.owner_epoch != t.old_epoch
            {
                return Err(CodecError::Inconsistent);
            }
            route.home_group_id = t.new_group.clone();
            route.owner_epoch = t.new_epoch;
            route.state = RouteState::Switched;
            t.status = TransferStatus::Switched;
        }
        DirectoryAction::Activate(w) => {
            if t.status != TransferStatus::Switched
                || current.home_group_id != t.new_group
                || current.owner_epoch != t.new_epoch
                || w.switched_directory_revision != current.directory_revision
                || w.installed_record_digest
                    != t.install
                        .as_ref()
                        .ok_or(CodecError::Inconsistent)?
                        .commit
                        .record_digest
                || !same_group_after(
                    t.install
                        .as_ref()
                        .ok_or(CodecError::Inconsistent)?
                        .commit
                        .log_id,
                    w.commit.log_id,
                )
            {
                return Err(CodecError::Inconsistent);
            }
            w.commit
                .verify(target, t.proof_digest(b"activate", &fields_activation(w))?)?;
            t.activation = Some(w.clone());
            t.status = TransferStatus::Active;
            route.state = RouteState::Active;
        }
        DirectoryAction::Retire(w) => {
            if t.status != TransferStatus::Active
                || current.home_group_id != t.new_group
                || current.owner_epoch != t.new_epoch
                || !same_group_after(
                    t.freeze
                        .as_ref()
                        .ok_or(CodecError::Inconsistent)?
                        .commit
                        .log_id,
                    w.commit.log_id,
                )
            {
                return Err(CodecError::Inconsistent);
            }
            nonzero(&w.archive_and_history_digest)?;
            nonzero(&w.resolved_unknown_and_hold_digest)?;
            w.commit
                .verify(source, t.proof_digest(b"retire", &fields_retire(w))?)?;
            t.retirement = Some(w.clone());
            t.status = TransferStatus::Retired;
            route.state = RouteState::Active;
        }
    }
    route.directory_revision = next_directory_revision;
    route.validate()?;
    t.require_current_route(&route)?;
    Ok(DirectoryPlan { route, transfer: t })
}
/// Domain-specific root transaction intent. Exact stable operation ID and
/// digest are persisted through the shared receipt mechanism on integration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DirectoryCommand {
    pub operation_id: Vec<u8>,
    pub route: MetaScopeRoute,
    pub effective_subject: Vec<u8>,
    pub required_capabilities: u64,
    pub absolute_deadline: InstantValue,
    pub action: DirectoryAction,
}
impl DirectoryCommand {
    pub fn canonical_intent_digest(&self) -> Result<[u8; 32], CodecError> {
        exact_id(&self.operation_id)?;
        exact_id(&self.effective_subject)?;
        self.route.validate()?;
        self.absolute_deadline.validate()?;
        let mut p = Vec::new();
        framed(&mut p, &self.operation_id)?;
        framed(&mut p, &self.route.cluster_incarnation)?;
        framed(&mut p, &self.route.group_id)?;
        framed(&mut p, &self.route.scope_id)?;
        put_u64(&mut p, self.route.authority_epoch);
        put_u64(&mut p, self.route.owner_epoch);
        put_u64(&mut p, self.route.directory_revision);
        framed(&mut p, &self.effective_subject)?;
        put_u64(&mut p, self.required_capabilities);
        self.absolute_deadline.append(&mut p);
        // Typed action digest includes exact immutable proof record and full
        // producing group/log identity. No generic deserialization or arbitrary KV.
        let proof = |p: &mut Vec<u8>, w: &VerifiedCommitWitness| -> Result<(), CodecError> {
            for id in [&w.cluster_incarnation, &w.group_id] {
                framed(p, id)?;
            }
            w.membership_log_id.append_payload(p);
            w.log_id.append_payload(p);
            p.extend(w.record_digest);
            Ok(())
        };
        match &self.action {
            DirectoryAction::Prepare {
                transfer_id,
                target_group,
                scope_graph_digest,
                required_capabilities,
            } => {
                p.push(1);
                framed(&mut p, transfer_id)?;
                framed(&mut p, target_group)?;
                p.extend(scope_graph_digest);
                put_u64(&mut p, *required_capabilities)
            }
            DirectoryAction::Copy(w) => {
                p.push(2);
                p.extend(fields_snapshot(w));
                proof(&mut p, &w.commit)?
            }
            DirectoryAction::CatchUp(w) => {
                p.push(3);
                p.extend(fields_delta(w));
                proof(&mut p, &w.commit)?
            }
            DirectoryAction::Freeze(w) => {
                p.push(4);
                p.extend(fields_freeze(w));
                proof(&mut p, &w.commit)?
            }
            DirectoryAction::Install(w) => {
                p.push(5);
                p.extend(fields_install(w));
                proof(&mut p, &w.commit)?
            }
            DirectoryAction::Switch => p.push(6),
            DirectoryAction::Activate(w) => {
                p.push(7);
                p.extend(fields_activation(w));
                proof(&mut p, &w.commit)?
            }
            DirectoryAction::Retire(w) => {
                p.push(8);
                p.extend(fields_retire(w));
                proof(&mut p, &w.commit)?
            }
        }
        Ok(digest(b"command", &p))
    }
}

pub const FEATURE_ROOT_DIRECTORY: u64 = 64;
const MAX_DIRECTORY_GROUP_PAYLOAD: usize = 300_000;
const MAX_DIRECTORY_SCOPE_PAYLOAD: usize = 4096;
fn read_id(c: &mut Cursor<'_>) -> Result<Vec<u8>, CodecError> {
    let id = read_frame(c, 128)?;
    exact_id(&id)?;
    Ok(id)
}
fn read_flag(c: &mut Cursor<'_>) -> Result<bool, CodecError> {
    match c.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::NonCanonical),
    }
}
pub fn max_group_encoded_bytes() -> Result<usize, CodecError> {
    crate::storage::max_encoded_envelope_bytes(MAX_DIRECTORY_GROUP_PAYLOAD)
}
impl GroupDescriptor {
    pub fn encode(&self, root_revision: u64) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        if root_revision == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        framed(&mut p, &self.cluster_incarnation)?;
        framed(&mut p, &self.group_id)?;
        self.membership_log_id.append_payload(&mut p);
        p.push(self.minimum_distinct_voter_domains);
        put_u64(&mut p, self.capability_set);
        p.push(self.voter_configs.len() as u8);
        for config in &self.voter_configs {
            p.push(config.len() as u8);
            for id in config {
                put_u64(&mut p, *id);
            }
        }
        p.push(u8::try_from(self.replica_nodes.len()).map_err(|_| CodecError::Bounds)?);
        for n in &self.replica_nodes {
            // Physical placement is canonical, but avoid duplicating its cluster and
            // group per record since the descriptor's exact identity is authoritative.
            put_u64(&mut p, n.placement.node_id);
            put_u64(&mut p, n.placement.storage_generation);
            p.push(u8::from(n.voter));
            framed(&mut p, n.failure_domain.as_bytes())?;
            framed(&mut p, n.peer_endpoint.as_bytes())?;
            p.extend(n.peer_certificate_sha256);
            framed(&mut p, &n.process_incarnation)?;
        }
        encode(
            Kind::DirectoryGroup,
            root_revision,
            FEATURE_ROOT_DIRECTORY,
            &p,
            MAX_DIRECTORY_GROUP_PAYLOAD,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, features, p) = decode(
            Kind::DirectoryGroup,
            bytes,
            FEATURE_ROOT_DIRECTORY,
            MAX_DIRECTORY_GROUP_PAYLOAD,
        )?;
        if features != FEATURE_ROOT_DIRECTORY {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let cluster_incarnation = read_id(&mut c)?;
        let group_id = read_id(&mut c)?;
        let membership_log_id = PersistedLogId {
            term: c.u64()?,
            node_id: c.u64()?,
            index: c.u64()?,
        };
        let minimum_distinct_voter_domains = c.u8()?;
        let capability_set = c.u64()?;
        let configs = c.u8()?;
        if !(1..=2).contains(&configs) {
            return Err(CodecError::Bounds);
        }
        let mut voter_configs = Vec::with_capacity(configs as usize);
        for _ in 0..configs {
            let n = c.u8()?;
            if ![1, 3, 5].contains(&n) {
                return Err(CodecError::Bounds);
            }
            let mut config = Vec::with_capacity(n as usize);
            for _ in 0..n {
                config.push(c.u64()?);
            }
            voter_configs.push(config);
        }
        let count = c.u8()?;
        if count == 0 || count > 32 {
            return Err(CodecError::Bounds);
        }
        let mut replica_nodes = Vec::with_capacity(count as usize);
        for _ in 0..count {
            let placement = GroupPlacementIdentity {
                cluster_incarnation: cluster_incarnation.clone(),
                group_id: group_id.clone(),
                node_id: c.u64()?,
                storage_generation: c.u64()?,
            };
            let voter = read_flag(&mut c)?;
            let failure_domain = read_text(&mut c)?;
            let peer_endpoint = read_text(&mut c)?;
            let peer_certificate_sha256 =
                c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
            let process_incarnation = read_id(&mut c)?;
            replica_nodes.push(ReplicaNode {
                placement,
                voter,
                failure_domain,
                peer_endpoint,
                peer_certificate_sha256,
                process_incarnation,
            });
        }
        c.finish()?;
        let v = Self {
            cluster_incarnation,
            group_id,
            replica_nodes,
            voter_configs,
            membership_log_id,
            minimum_distinct_voter_domains,
            capability_set,
        };
        if v.encode(rev)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
    pub fn require_peer(
        &self,
        node_id: u64,
        storage_generation: u64,
        certificate_sha256: [u8; 32],
    ) -> Result<&ReplicaNode, CodecError> {
        self.validate()?;
        let n = self
            .replica_nodes
            .iter()
            .find(|n| n.placement.node_id == node_id)
            .ok_or(CodecError::Inconsistent)?;
        if n.placement.storage_generation != storage_generation
            || n.peer_certificate_sha256 != certificate_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(n)
    }
}
impl ScopeRoute {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        let mut p = Vec::new();
        self.binding()?.append(&mut p)?;
        match &self.parent_id {
            None => p.push(0),
            Some(v) => {
                p.push(1);
                framed(&mut p, v)?;
            }
        }
        match &self.coverage {
            CoverageRange::SingletonSystem => p.push(1),
            CoverageRange::Bounded { lower, upper } => {
                p.push(2);
                framed(&mut p, lower)?;
                framed(&mut p, upper)?;
            }
            CoverageRange::OpenEnded { lower } => {
                p.push(3);
                framed(&mut p, lower)?;
            }
        }
        p.push(match self.state {
            RouteState::Active => 1,
            RouteState::Prepared => 2,
            RouteState::Copying => 3,
            RouteState::CaughtUp => 4,
            RouteState::Frozen => 5,
            RouteState::Installed => 6,
            RouteState::Switched => 7,
            RouteState::Provisioning => 8,
        });
        match &self.transfer_id {
            None => p.push(0),
            Some(v) => {
                p.push(1);
                framed(&mut p, v)?;
            }
        }
        encode(
            Kind::DirectoryScope,
            self.directory_revision,
            FEATURE_ROOT_DIRECTORY,
            &p,
            MAX_DIRECTORY_SCOPE_PAYLOAD,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (rev, features, p) = decode(
            Kind::DirectoryScope,
            bytes,
            FEATURE_ROOT_DIRECTORY,
            MAX_DIRECTORY_SCOPE_PAYLOAD,
        )?;
        if features != FEATURE_ROOT_DIRECTORY {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let route = MetaScopeRoute::read(&mut c)?;
        let parent_id = if read_flag(&mut c)? {
            Some(read_id(&mut c)?)
        } else {
            None
        };
        let coverage = match c.u8()? {
            1 => CoverageRange::SingletonSystem,
            2 => CoverageRange::Bounded {
                lower: read_frame(&mut c, 128)?,
                upper: read_frame(&mut c, 128)?,
            },
            3 => CoverageRange::OpenEnded {
                lower: read_frame(&mut c, 128)?,
            },
            _ => return Err(CodecError::NonCanonical),
        };
        let state = match c.u8()? {
            1 => RouteState::Active,
            2 => RouteState::Prepared,
            3 => RouteState::Copying,
            4 => RouteState::CaughtUp,
            5 => RouteState::Frozen,
            6 => RouteState::Installed,
            7 => RouteState::Switched,
            8 => RouteState::Provisioning,
            _ => return Err(CodecError::NonCanonical),
        };
        let transfer_id = if read_flag(&mut c)? {
            Some(read_id(&mut c)?)
        } else {
            None
        };
        c.finish()?;
        let v = Self {
            cluster_incarnation: route.cluster_incarnation,
            stable_scope_id: route.scope_id,
            parent_id,
            coverage,
            home_group_id: route.group_id,
            owner_epoch: route.owner_epoch,
            directory_revision: route.directory_revision,
            authority_epoch: route.authority_epoch,
            state,
            transfer_id,
        };
        if v.directory_revision != rev || v.encode()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}

const MAX_DIRECTORY_TRANSFER_PAYLOAD: usize = 16384;
fn append_witness(w: &VerifiedCommitWitness, p: &mut Vec<u8>) -> Result<(), CodecError> {
    exact_id(&w.cluster_incarnation)?;
    exact_id(&w.group_id)?;
    if !w.membership_log_id.at_or_before(w.log_id) || w.log_id.index == 0 {
        return Err(CodecError::Bounds);
    }
    nonzero(&w.record_digest)?;
    framed(p, &w.cluster_incarnation)?;
    framed(p, &w.group_id)?;
    w.membership_log_id.append_payload(p);
    w.log_id.append_payload(p);
    p.extend(w.record_digest);
    Ok(())
}
fn read_hash(c: &mut Cursor<'_>) -> Result<[u8; 32], CodecError> {
    let v = c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
    nonzero(&v)?;
    Ok(v)
}
fn read_witness(c: &mut Cursor<'_>) -> Result<VerifiedCommitWitness, CodecError> {
    let v = VerifiedCommitWitness {
        cluster_incarnation: read_id(c)?,
        group_id: read_id(c)?,
        membership_log_id: PersistedLogId {
            term: c.u64()?,
            node_id: c.u64()?,
            index: c.u64()?,
        },
        log_id: PersistedLogId {
            term: c.u64()?,
            node_id: c.u64()?,
            index: c.u64()?,
        },
        record_digest: read_hash(c)?,
    };
    append_witness(&v, &mut Vec::new())?;
    Ok(v)
}
fn check_historical(
    t: &Transfer,
    w: &VerifiedCommitWitness,
    group: &[u8],
    kind: &[u8],
    fields: &[u8],
) -> Result<(), CodecError> {
    append_witness(w, &mut Vec::new())?;
    if w.cluster_incarnation != t.cluster_incarnation
        || w.group_id != group
        || w.record_digest != t.proof_digest(kind, fields)?
    {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}
impl Transfer {
    fn validate_persisted(&self, root_revision: u64) -> Result<(), CodecError> {
        self.frame()?;
        if root_revision < self.prepare_directory_revision {
            return Err(CodecError::Inconsistent);
        }
        let snapshot_expected = self.status != TransferStatus::Prepared;
        let freeze_expected = matches!(
            self.status,
            TransferStatus::Frozen
                | TransferStatus::Installed
                | TransferStatus::Switched
                | TransferStatus::Active
                | TransferStatus::Retired
        );
        let install_expected = matches!(
            self.status,
            TransferStatus::Installed
                | TransferStatus::Switched
                | TransferStatus::Active
                | TransferStatus::Retired
        );
        let activation_expected = matches!(
            self.status,
            TransferStatus::Active | TransferStatus::Retired
        );
        if self.snapshot.is_some() != snapshot_expected
            || self.freeze.is_some() != freeze_expected
            || self.install.is_some() != install_expected
            || self.activation.is_some() != activation_expected
            || self.retirement.is_some() != (self.status == TransferStatus::Retired)
            || self.delta.is_some()
                && matches!(
                    self.status,
                    TransferStatus::Prepared | TransferStatus::Copying
                )
            || self.status == TransferStatus::CaughtUp && self.delta.is_none()
        {
            return Err(CodecError::Inconsistent);
        }
        if let Some(w) = &self.snapshot {
            if w.base_revision == 0 || w.commit.log_id.index != w.base_revision {
                return Err(CodecError::Inconsistent);
            }
            nonzero(&w.manifest_digest)?;
            nonzero(&w.semantic_digest)?;
            check_historical(
                self,
                &w.commit,
                &self.old_group,
                b"snapshot",
                &fields_snapshot(w),
            )?;
        }
        if let Some(w) = &self.delta {
            let base = self.snapshot.as_ref().ok_or(CodecError::Inconsistent)?;
            if !same_group_after(base.commit.log_id, w.commit.log_id)
                || w.previous_sequence < base.base_sequence
                || w.last_sequence <= w.previous_sequence
                || w.source_revision <= base.base_revision
                || w.commit.log_id.index != w.source_revision
            {
                return Err(CodecError::Inconsistent);
            }
            nonzero(&w.semantic_digest)?;
            nonzero(&w.transaction_group_digest)?;
            check_historical(self, &w.commit, &self.old_group, b"delta", &fields_delta(w))?;
        }
        if let Some(w) = &self.freeze {
            let base = self.snapshot.as_ref().ok_or(CodecError::Inconsistent)?;
            let prior = self
                .delta
                .as_ref()
                .map_or(base.base_sequence, |d| d.last_sequence);
            let before = self
                .delta
                .as_ref()
                .map_or(base.base_revision, |d| d.source_revision);
            let prior_log = self
                .delta
                .as_ref()
                .map_or(base.commit.log_id, |d| d.commit.log_id);
            if !same_group_after(prior_log, w.commit.log_id)
                || w.previous_sequence != prior
                || w.final_sequence < prior
                || w.final_revision <= before
                || w.commit.log_id.index != w.final_revision
                || (w.final_sequence > prior) != w.tail_transaction_group_digest.is_some()
            {
                return Err(CodecError::Inconsistent);
            }
            nonzero(&w.semantic_digest)?;
            nonzero(&w.original_safety_digest)?;
            if let Some(v) = &w.tail_transaction_group_digest {
                nonzero(v)?;
            }
            check_historical(
                self,
                &w.commit,
                &self.old_group,
                b"freeze",
                &fields_freeze(w),
            )?;
        }
        if let Some(w) = &self.install {
            let f = self.freeze.as_ref().ok_or(CodecError::Inconsistent)?;
            if w.source_final_revision != f.final_revision
                || w.source_final_sequence != f.final_sequence
                || w.semantic_digest != f.semantic_digest
            {
                return Err(CodecError::Inconsistent);
            }
            check_historical(
                self,
                &w.commit,
                &self.new_group,
                b"install",
                &fields_install(w),
            )?;
        }
        if let Some(w) = &self.activation {
            let i = self.install.as_ref().ok_or(CodecError::Inconsistent)?;
            if w.switched_directory_revision <= self.prepare_directory_revision
                || w.switched_directory_revision >= root_revision
                || w.installed_record_digest != i.commit.record_digest
                || !same_group_after(i.commit.log_id, w.commit.log_id)
            {
                return Err(CodecError::Inconsistent);
            }
            check_historical(
                self,
                &w.commit,
                &self.new_group,
                b"activate",
                &fields_activation(w),
            )?;
        }
        if let Some(w) = &self.retirement {
            if !same_group_after(
                self.freeze
                    .as_ref()
                    .ok_or(CodecError::Inconsistent)?
                    .commit
                    .log_id,
                w.commit.log_id,
            ) {
                return Err(CodecError::Inconsistent);
            }
            nonzero(&w.archive_and_history_digest)?;
            nonzero(&w.resolved_unknown_and_hold_digest)?;
            check_historical(
                self,
                &w.commit,
                &self.old_group,
                b"retire",
                &fields_retire(w),
            )?;
        }
        Ok(())
    }
    pub fn encode(&self, root_revision: u64) -> Result<Vec<u8>, CodecError> {
        self.validate_persisted(root_revision)?;
        let mut p = self.frame()?;
        p.push(match self.status {
            TransferStatus::Prepared => 1,
            TransferStatus::Copying => 2,
            TransferStatus::CaughtUp => 3,
            TransferStatus::Frozen => 4,
            TransferStatus::Installed => 5,
            TransferStatus::Switched => 6,
            TransferStatus::Active => 7,
            TransferStatus::Retired => 8,
        });
        macro_rules! witness {
            ($field:ident,$fields:ident) => {
                match &self.$field {
                    None => p.push(0),
                    Some(w) => {
                        p.push(1);
                        p.extend($fields(w));
                        append_witness(&w.commit, &mut p)?;
                    }
                }
            };
        }
        witness!(snapshot, fields_snapshot);
        witness!(delta, fields_delta);
        witness!(freeze, fields_freeze);
        witness!(install, fields_install);
        witness!(activation, fields_activation);
        witness!(retirement, fields_retire);
        encode(
            Kind::DirectoryTransfer,
            root_revision,
            FEATURE_ROOT_DIRECTORY,
            &p,
            MAX_DIRECTORY_TRANSFER_PAYLOAD,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, features, p) = decode(
            Kind::DirectoryTransfer,
            bytes,
            FEATURE_ROOT_DIRECTORY,
            MAX_DIRECTORY_TRANSFER_PAYLOAD,
        )?;
        if features != FEATURE_ROOT_DIRECTORY {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let transfer_id = read_id(&mut c)?;
        let scope_id = read_id(&mut c)?;
        let cluster_incarnation = read_id(&mut c)?;
        let old_group = read_id(&mut c)?;
        let new_group = read_id(&mut c)?;
        let old_epoch = c.u64()?;
        let new_epoch = c.u64()?;
        let authority_epoch = c.u64()?;
        let prepare_directory_revision = c.u64()?;
        let required_capabilities = c.u64()?;
        let scope_graph_digest = read_hash(&mut c)?;
        let status = match c.u8()? {
            1 => TransferStatus::Prepared,
            2 => TransferStatus::Copying,
            3 => TransferStatus::CaughtUp,
            4 => TransferStatus::Frozen,
            5 => TransferStatus::Installed,
            6 => TransferStatus::Switched,
            7 => TransferStatus::Active,
            8 => TransferStatus::Retired,
            _ => return Err(CodecError::NonCanonical),
        };
        let snapshot = if read_flag(&mut c)? {
            Some(SnapshotWitness {
                base_revision: c.u64()?,
                base_sequence: c.u64()?,
                manifest_digest: read_hash(&mut c)?,
                semantic_digest: read_hash(&mut c)?,
                commit: read_witness(&mut c)?,
            })
        } else {
            None
        };
        let delta = if read_flag(&mut c)? {
            Some(DeltaWitness {
                previous_sequence: c.u64()?,
                last_sequence: c.u64()?,
                source_revision: c.u64()?,
                semantic_digest: read_hash(&mut c)?,
                transaction_group_digest: read_hash(&mut c)?,
                commit: read_witness(&mut c)?,
            })
        } else {
            None
        };
        let freeze = if read_flag(&mut c)? {
            Some(FreezeWitness {
                final_revision: c.u64()?,
                previous_sequence: c.u64()?,
                final_sequence: c.u64()?,
                tail_transaction_group_digest: if read_flag(&mut c)? {
                    Some(read_hash(&mut c)?)
                } else {
                    None
                },
                semantic_digest: read_hash(&mut c)?,
                original_safety_digest: read_hash(&mut c)?,
                commit: read_witness(&mut c)?,
            })
        } else {
            None
        };
        let install = if read_flag(&mut c)? {
            Some(InstallWitness {
                source_final_revision: c.u64()?,
                source_final_sequence: c.u64()?,
                semantic_digest: read_hash(&mut c)?,
                commit: read_witness(&mut c)?,
            })
        } else {
            None
        };
        let activation = if read_flag(&mut c)? {
            Some(ActivationWitness {
                switched_directory_revision: c.u64()?,
                installed_record_digest: read_hash(&mut c)?,
                commit: read_witness(&mut c)?,
            })
        } else {
            None
        };
        let retirement = if read_flag(&mut c)? {
            Some(RetentionWitness {
                archive_and_history_digest: read_hash(&mut c)?,
                resolved_unknown_and_hold_digest: read_hash(&mut c)?,
                commit: read_witness(&mut c)?,
            })
        } else {
            None
        };
        c.finish()?;
        let v = Self {
            transfer_id,
            scope_id,
            cluster_incarnation,
            old_group,
            new_group,
            old_epoch,
            new_epoch,
            authority_epoch,
            prepare_directory_revision,
            required_capabilities,
            scope_graph_digest,
            status,
            snapshot,
            delta,
            freeze,
            install,
            activation,
            retirement,
        };
        if v.encode(rev)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
}
fn directory_key(generation: u64, tag: u8, target: &[u8]) -> Result<Vec<u8>, CodecError> {
    exact_id(target)?;
    let mut k = crate::state::generation_prefix(generation)?;
    k.extend([tag, 1]);
    framed(&mut k, ROOT_DIRECTORY_SCOPE)?;
    framed(&mut k, target)?;
    Ok(k)
}
pub fn group_key(generation: u64, group_id: &[u8]) -> Result<Vec<u8>, CodecError> {
    directory_key(generation, 23, group_id)
}
pub fn scope_key(generation: u64, scope_id: &[u8]) -> Result<Vec<u8>, CodecError> {
    directory_key(generation, 24, scope_id)
}
pub fn transfer_key(generation: u64, transfer_id: &[u8]) -> Result<Vec<u8>, CodecError> {
    directory_key(generation, 25, transfer_id)
}

pub fn directory_budget_key(generation: u64) -> Result<Vec<u8>, CodecError> {
    let mut k = crate::state::generation_prefix(generation)?;
    k.extend([26, 1]);
    framed(&mut k, ROOT_DIRECTORY_SCOPE)?;
    Ok(k)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DirectoryBudget {
    pub max_groups: u64,
    pub max_scopes: u64,
    pub max_transfers: u64,
    pub max_actors: u64,
    pub max_bytes: u64,
    pub groups: u64,
    pub scopes: u64,
    pub transfers: u64,
    pub actors: u64,
    pub bytes: u64,
    pub reserved_group_bytes: u64,
}
impl DirectoryBudget {
    /// Every group has a descriptor. Every nonroot group also needs a
    /// provisioning witness. Each actor has enrollment and process rows.
    pub fn max_directory_records(&self) -> Option<u64> {
        self.max_groups
            .checked_mul(2)?
            .checked_sub(1)?
            .checked_add(self.max_scopes)?
            .checked_add(self.max_transfers)?
            .checked_add(self.max_actors.checked_mul(2)?)
    }
    pub fn validate(&self) -> Result<(), CodecError> {
        if [
            self.max_groups,
            self.max_scopes,
            self.max_transfers,
            self.max_actors,
            self.max_bytes,
        ]
        .contains(&0)
            || self.groups > self.max_groups
            || self.scopes > self.max_scopes
            || self.transfers > self.max_transfers
            || self.actors > self.max_actors
            || self
                .bytes
                .checked_add(self.reserved_group_bytes)
                .is_none_or(|n| n > self.max_bytes)
            || self.groups == 0 && self.reserved_group_bytes != 0
            || ((self.groups == 0 && self.scopes == 0 && self.transfers == 0 && self.actors == 0)
                != (self.bytes == 0))
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn encode(&self, rev: u64) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        if rev == 0 && self.bytes != 0 {
            return Err(CodecError::Inconsistent);
        }
        let mut p = Vec::with_capacity(88);
        for v in [
            self.max_groups,
            self.max_scopes,
            self.max_transfers,
            self.max_actors,
            self.max_bytes,
            self.groups,
            self.scopes,
            self.transfers,
            self.actors,
            self.bytes,
            self.reserved_group_bytes,
        ] {
            put_u64(&mut p, v)
        }
        encode(Kind::DirectoryBudget, rev, FEATURE_ROOT_DIRECTORY, &p, 88)
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, features, p) = decode(Kind::DirectoryBudget, bytes, FEATURE_ROOT_DIRECTORY, 88)?;
        if features != FEATURE_ROOT_DIRECTORY {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            max_groups: c.u64()?,
            max_scopes: c.u64()?,
            max_transfers: c.u64()?,
            max_actors: c.u64()?,
            max_bytes: c.u64()?,
            groups: c.u64()?,
            scopes: c.u64()?,
            transfers: c.u64()?,
            actors: c.u64()?,
            bytes: c.u64()?,
            reserved_group_bytes: c.u64()?,
        };
        c.finish()?;
        if v.encode(rev)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
}

/// Explicit current role enrollment by verified TLS leaf. No claimant-supplied
/// authority: this stored root record is checked against the registry cell.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RootActorRole {
    Coordinator,
    Worker,
    Administrator,
    AuthenticationIssuer,
    BackupProvider,
    Shuffle,
    CatalogConfigProvider,
    QueryJournalProvider,
    SemanticDefinitionProvider,
    QualityResultProvider,
    TaskWindow,
}
impl RootActorRole {
    fn number(&self) -> u8 {
        match self {
            RootActorRole::Coordinator => 1,
            RootActorRole::Worker => 2,
            RootActorRole::Administrator => 3,
            RootActorRole::AuthenticationIssuer => 4,
            RootActorRole::BackupProvider => 5,
            RootActorRole::Shuffle => 6,
            RootActorRole::CatalogConfigProvider => 7,
            RootActorRole::QueryJournalProvider => 8,
            RootActorRole::SemanticDefinitionProvider => 9,
            RootActorRole::QualityResultProvider => 10,
            RootActorRole::TaskWindow => 11,
        }
    }
    fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(match c.u8()? {
            1 => RootActorRole::Coordinator,
            2 => RootActorRole::Worker,
            3 => RootActorRole::Administrator,
            4 => RootActorRole::AuthenticationIssuer,
            5 => RootActorRole::BackupProvider,
            6 => RootActorRole::Shuffle,
            7 => RootActorRole::CatalogConfigProvider,
            8 => RootActorRole::QueryJournalProvider,
            9 => RootActorRole::SemanticDefinitionProvider,
            10 => RootActorRole::QualityResultProvider,
            11 => RootActorRole::TaskWindow,
            _ => return Err(CodecError::NonCanonical),
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RootActorEnrollment {
    pub cluster_incarnation: Vec<u8>,
    pub certificate_sha256: [u8; 32],
    pub role: RootActorRole,
    pub logical_id: String,
    pub process_incarnation: String,
    pub worker_admission_domain_id: Option<String>,
    pub root_authority_epoch: u64,
    pub registry_authority_epoch: u64,
    pub active: bool,
    pub allowed_scopes: Vec<Vec<u8>>,
    pub qualified_worker_pool_id: Option<String>,
}
impl RootActorEnrollment {
    /// Permanent process identity, retained after revocation for transport fencing.
    /// Callers must separately authorize the selected enrollment and its epochs.
    pub fn worker_identity(&self) -> Result<WorkerIdentity, CodecError> {
        if self.role != RootActorRole::Worker {
            return Err(CodecError::Inconsistent);
        }
        let identity = WorkerIdentity {
            worker_id: self.logical_id.clone(),
            admission_domain_id: self
                .worker_admission_domain_id
                .clone()
                .ok_or(CodecError::Inconsistent)?,
            incarnation_id: self.process_incarnation.clone(),
        };
        identity.validate()?;
        Ok(identity)
    }
    pub fn encode(&self, rev: u64) -> Result<Vec<u8>, CodecError> {
        exact_id(&self.cluster_incarnation)?;
        nonzero(&self.certificate_sha256)?;
        text(&self.logical_id)?;
        text(&self.process_incarnation)?;
        if self.logical_id.chars().count() > 128
            || self.process_incarnation.chars().count() > 64
            || self.logical_id.contains('\0')
            || self.process_incarnation.contains('\0')
        {
            return Err(CodecError::Bounds);
        }
        if match (&self.role, &self.worker_admission_domain_id) {
            (RootActorRole::Worker, Some(id)) => {
                !canonical_uuid(id) || !canonical_uuid(&self.process_incarnation)
            }
            (RootActorRole::Worker, None) | (_, Some(_)) => true,
            _ => false,
        } {
            return Err(CodecError::Inconsistent);
        }
        if matches!(
            self.role,
            RootActorRole::Administrator | RootActorRole::BackupProvider
        ) && (self.allowed_scopes.as_slice() != [ROOT_DIRECTORY_SCOPE.to_vec()]
            || self.registry_authority_epoch != self.root_authority_epoch)
        {
            return Err(CodecError::Inconsistent);
        }
        if self.role == RootActorRole::Worker
            && self.allowed_scopes.as_slice() != [crate::worker::WORKER_REGISTRY_SCOPE.to_vec()]
        {
            return Err(CodecError::Inconsistent);
        }
        if self.role == RootActorRole::AuthenticationIssuer
            && self.allowed_scopes.as_slice() != [SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec()]
        {
            return Err(CodecError::Inconsistent);
        }
        if self.role == RootActorRole::Coordinator
            && self
                .allowed_scopes
                .binary_search(&crate::coordinator::COORDINATOR_REGISTRY_SCOPE.to_vec())
                .is_err()
        {
            return Err(CodecError::Inconsistent);
        }
        if matches!(
            self.role,
            RootActorRole::QueryJournalProvider | RootActorRole::TaskWindow
        ) && self.allowed_scopes.as_slice() != [EXECUTION_OWNER_SCOPE.to_vec()]
        {
            return Err(CodecError::Inconsistent);
        }
        if matches!(
            self.role,
            RootActorRole::CatalogConfigProvider
                | RootActorRole::QualityResultProvider
                | RootActorRole::SemanticDefinitionProvider
        ) && self.allowed_scopes.as_slice() != [SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec()]
        {
            return Err(CodecError::Inconsistent);
        }
        if self.role == RootActorRole::Shuffle
            && self.allowed_scopes.as_slice() != [SHUFFLE_CUSTODY_SCOPE.to_vec()]
        {
            return Err(CodecError::Inconsistent);
        }
        if rev == 0
            || self.root_authority_epoch == 0
            || self.registry_authority_epoch == 0
            || self.allowed_scopes.len() > 64
            || self.allowed_scopes.windows(2).any(|w| w[0] >= w[1])
            || self.active && self.allowed_scopes.is_empty()
        {
            return Err(CodecError::Inconsistent);
        }
        validate_qualified_worker_pool_id(self.qualified_worker_pool_id.as_deref())?;
        if self.role != RootActorRole::Worker && self.qualified_worker_pool_id.is_some() {
            return Err(CodecError::Inconsistent);
        }
        let mut p = Vec::new();
        framed(&mut p, &self.cluster_incarnation)?;
        p.extend(self.certificate_sha256);
        p.push(self.role.number());
        framed(&mut p, self.logical_id.as_bytes())?;
        framed(&mut p, self.process_incarnation.as_bytes())?;
        match &self.worker_admission_domain_id {
            None => p.push(0),
            Some(id) => {
                p.push(1);
                framed(&mut p, id.as_bytes())?
            }
        }
        put_u64(&mut p, self.root_authority_epoch);
        put_u64(&mut p, self.registry_authority_epoch);
        p.push(u8::from(self.active));
        p.push(self.allowed_scopes.len() as u8);
        for scope in &self.allowed_scopes {
            exact_id(scope)?;
            framed(&mut p, scope)?;
        }
        match &self.qualified_worker_pool_id {
            None => p.push(0),
            Some(pool) => {
                p.push(1);
                framed(&mut p, pool.as_bytes())?;
            }
        }
        encode(
            Kind::RootActorEnrollment,
            rev,
            FEATURE_ROOT_DIRECTORY,
            &p,
            16384,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, features, p) = decode(
            Kind::RootActorEnrollment,
            bytes,
            FEATURE_ROOT_DIRECTORY,
            16384,
        )?;
        if features != FEATURE_ROOT_DIRECTORY {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let cluster_incarnation = read_id(&mut c)?;
        let certificate_sha256 = c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
        let role = RootActorRole::read(&mut c)?;
        let logical_id = read_text(&mut c)?;
        let process_incarnation = read_text(&mut c)?;
        let worker_admission_domain_id = if read_flag(&mut c)? {
            Some(read_text(&mut c)?)
        } else {
            None
        };
        let root_authority_epoch = c.u64()?;
        let registry_authority_epoch = c.u64()?;
        let active = read_flag(&mut c)?;
        let count = c.u8()?;
        if count > 64 {
            return Err(CodecError::Bounds);
        }
        let mut allowed_scopes = Vec::with_capacity(count as usize);
        for _ in 0..count {
            allowed_scopes.push(read_id(&mut c)?)
        }
        let qualified_worker_pool_id = if read_flag(&mut c)? {
            Some(String::from_utf8(read_frame(&mut c, 1020)?).map_err(|_| CodecError::Utf8)?)
        } else {
            None
        };
        c.finish()?;
        let v = Self {
            cluster_incarnation,
            certificate_sha256,
            role,
            logical_id,
            process_incarnation,
            worker_admission_domain_id,
            root_authority_epoch,
            registry_authority_epoch,
            active,
            allowed_scopes,
            qualified_worker_pool_id,
        };
        if v.encode(rev)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
    pub fn permits_coordinator_read(
        &self,
        root: &MetaScopeRoute,
        registry: &MetaScopeRoute,
        target: &MetaScopeRoute,
        cert: [u8; 32],
    ) -> bool {
        self.active
            && self.role == RootActorRole::Coordinator
            && self.certificate_sha256 == cert
            && self.cluster_incarnation == root.cluster_incarnation
            && self.cluster_incarnation == registry.cluster_incarnation
            && self.cluster_incarnation == target.cluster_incarnation
            && self.root_authority_epoch == root.authority_epoch
            && self.registry_authority_epoch == registry.authority_epoch
            && self.allowed_scopes.binary_search(&target.scope_id).is_ok()
    }
    /// Independent TaskWindow identity bound to one Coordinator process, never
    /// the ordinary Coordinator certificate. The live coordinator lease is
    /// still checked separately by the caller before any operation.
    pub fn permits_task_window_read(
        &self,
        root: &MetaScopeRoute,
        target: &MetaScopeRoute,
        cert: [u8; 32],
    ) -> bool {
        self.active
            && self.role == RootActorRole::TaskWindow
            && self.certificate_sha256 == cert
            && self.cluster_incarnation == root.cluster_incarnation
            && self.cluster_incarnation == target.cluster_incarnation
            && self.root_authority_epoch == root.authority_epoch
            && self.registry_authority_epoch == target.authority_epoch
            && target.scope_id == EXECUTION_OWNER_SCOPE
            && self.allowed_scopes.as_slice() == [EXECUTION_OWNER_SCOPE.to_vec()]
    }
    /// Narrow self-read grant for one active enrolled Worker's own exact
    /// current-member point. It grants no List/Watch/peer or other Worker access.
    pub fn permits_worker_self_read(
        &self,
        root: &MetaScopeRoute,
        target: &MetaScopeRoute,
        cert: [u8; 32],
        worker_id: &str,
    ) -> bool {
        cert != [0; 32]
            && root.validate().is_ok()
            && target.validate().is_ok()
            && self.active
            && self.role == RootActorRole::Worker
            && self.certificate_sha256 == cert
            && self.cluster_incarnation == root.cluster_incarnation
            && self.cluster_incarnation == target.cluster_incarnation
            && root.scope_id == ROOT_DIRECTORY_SCOPE
            && self.root_authority_epoch == root.authority_epoch
            && self.registry_authority_epoch == target.authority_epoch
            && target.scope_id == crate::worker::WORKER_REGISTRY_SCOPE
            && self.allowed_scopes.as_slice() == [crate::worker::WORKER_REGISTRY_SCOPE.to_vec()]
            && self.worker_admission_domain_id.is_some()
            && self.logical_id == worker_id
    }
}
pub fn actor_enrollment_key(generation: u64, certificate: [u8; 32]) -> Result<Vec<u8>, CodecError> {
    nonzero(&certificate)?;
    directory_key(generation, 28, &certificate)
}
pub fn actor_enrollment_range(generation: u64) -> Result<(Vec<u8>, Vec<u8>), CodecError> {
    let start = actor_enrollment_prefix(generation)?;
    let end = crate::state::prefix_upper_bound(&start)?;
    Ok((start, end))
}
fn actor_enrollment_prefix(generation: u64) -> Result<Vec<u8>, CodecError> {
    let mut k = crate::state::generation_prefix(generation)?;
    k.extend([28, 1]);
    let len = u16::try_from(ROOT_DIRECTORY_SCOPE.len()).map_err(|_| CodecError::Bounds)?;
    k.extend(len.to_be_bytes());
    k.extend(ROOT_DIRECTORY_SCOPE);
    Ok(k)
}

/// Permanent root process index. A process cannot enroll a second leaf, even
/// after revocation; replacement requires a fresh admitted incarnation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootActorProcess {
    pub certificate_sha256: [u8; 32],
    pub identity: Vec<u8>,
}
impl RootActorEnrollment {
    pub fn process_identity(&self) -> Result<Vec<u8>, CodecError> {
        self.encode(1)?;
        if self.role == RootActorRole::Worker {
            return RootActorProcess::worker_identity(&self.worker_identity()?);
        }
        let mut p = Vec::new();
        p.push(self.role.number());
        framed(&mut p, self.logical_id.as_bytes())?;
        framed(&mut p, self.process_incarnation.as_bytes())?;
        match &self.worker_admission_domain_id {
            None => p.push(0),
            Some(id) => {
                p.push(1);
                framed(&mut p, id.as_bytes())?
            }
        }
        Ok(p)
    }
}
impl RootActorProcess {
    fn worker_identity(worker: &WorkerIdentity) -> Result<Vec<u8>, CodecError> {
        worker.validate()?;
        let mut identity = vec![2];
        framed(&mut identity, worker.worker_id.as_bytes())?;
        framed(&mut identity, worker.incarnation_id.as_bytes())?;
        identity.push(1);
        framed(&mut identity, worker.admission_domain_id.as_bytes())?;
        Ok(identity)
    }
    fn identity_key(generation: u64, identity: &[u8]) -> Result<Vec<u8>, CodecError> {
        let mut key = crate::state::generation_prefix(generation)?;
        key.extend([34, 1]);
        framed(&mut key, ROOT_DIRECTORY_SCOPE)?;
        framed(&mut key, identity)?;
        Ok(key)
    }
    pub fn worker_identity_key(
        generation: u64,
        worker: &crate::worker::WorkerIdentity,
    ) -> Result<Vec<u8>, CodecError> {
        Self::identity_key(generation, &Self::worker_identity(worker)?)
    }
    pub fn for_actor(actor: &RootActorEnrollment) -> Result<Self, CodecError> {
        Ok(Self {
            certificate_sha256: actor.certificate_sha256,
            identity: actor.process_identity()?,
        })
    }
    fn validate(&self) -> Result<(), CodecError> {
        nonzero(&self.certificate_sha256)?;
        let mut c = Cursor::new(&self.identity);
        let role = RootActorRole::read(&mut c)?;
        let logical = read_text(&mut c)?;
        let process = read_text(&mut c)?;
        if logical.chars().count() > 128
            || process.chars().count() > 64
            || logical.contains('\0')
            || process.contains('\0')
        {
            return Err(CodecError::Bounds);
        }
        let admission = if read_flag(&mut c)? {
            Some(read_text(&mut c)?)
        } else {
            None
        };
        c.finish()?;
        match (role, admission) {
            (RootActorRole::Worker, Some(id))
                if canonical_uuid(&id) && canonical_uuid(&process) =>
            {
                Ok(())
            }
            (RootActorRole::Worker, _) => Err(CodecError::Inconsistent),
            (_, None) => Ok(()),
            _ => Err(CodecError::Inconsistent),
        }
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        if revision == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = self.certificate_sha256.to_vec();
        framed(&mut p, &self.identity)?;
        encode(
            Kind::RootActorProcess,
            revision,
            FEATURE_ROOT_DIRECTORY,
            &p,
            1024,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, features, p) =
            decode(Kind::RootActorProcess, bytes, FEATURE_ROOT_DIRECTORY, 1024)?;
        if features != FEATURE_ROOT_DIRECTORY {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            certificate_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            identity: read_frame(&mut c, 1024)?,
        };
        c.finish()?;
        if v.encode(rev)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        Self::identity_key(generation, &self.identity)
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum DirectoryRelativeValue {
    Group(GroupDescriptor),
    Scope(ScopeRoute),
    Transfer(Transfer),
    Budget(DirectoryBudget),
    Actor(RootActorEnrollment),
    ActorProcess(RootActorProcess),
    GenesisHistory(crate::root::genesis::RootGenesisHistory),
    GroupCapacity(crate::root::scope::GroupScopeCapacity),
    ScopeRecoveryPending(crate::root::scope::ScopeRecoveryPending),
    FloorAdvancePending(crate::group::floor::advance::FloorAdvancePending),
    GroupRecoveryFloor(crate::group::floor::GroupRecoveryFloor),
    ScopeRecoveryQualified(crate::scope::recovery::release::ScopeRecoveryQualified),
    GroupProvision(crate::group::provision::GroupProvisionWitness),
}
#[derive(Debug, Eq, PartialEq)]
pub struct DirectoryRelativeRecord {
    pub revision: u64,
    pub scope_id: Vec<u8>,
    pub value: DirectoryRelativeValue,
}
pub fn validate_directory_relative_record(
    auxiliary: bool,
    key: &[u8],
    value: &[u8],
) -> Result<DirectoryRelativeRecord, CodecError> {
    if auxiliary {
        return Err(CodecError::Kind);
    }
    let mut c = Cursor::new(key);
    let tag = c.u8()?;
    if c.u8()? != 1 {
        return Err(CodecError::Schema);
    }
    let scope = read_id(&mut c)?;
    if scope != ROOT_DIRECTORY_SCOPE {
        return Err(CodecError::Inconsistent);
    }
    let (revision, value) = match tag {
        23 => {
            let id = read_id(&mut c)?;
            let (rev, v) = GroupDescriptor::decode(value)?;
            if v.group_id != id {
                return Err(CodecError::Inconsistent);
            }
            (rev, DirectoryRelativeValue::Group(v))
        }
        24 => {
            let id = read_id(&mut c)?;
            let v = ScopeRoute::decode(value)?;
            if v.stable_scope_id != id {
                return Err(CodecError::Inconsistent);
            }
            (v.directory_revision, DirectoryRelativeValue::Scope(v))
        }
        25 => {
            let id = read_id(&mut c)?;
            let (rev, v) = Transfer::decode(value)?;
            if v.transfer_id != id {
                return Err(CodecError::Inconsistent);
            }
            (rev, DirectoryRelativeValue::Transfer(v))
        }
        26 => {
            let (rev, v) = DirectoryBudget::decode(value)?;
            (rev, DirectoryRelativeValue::Budget(v))
        }
        28 => {
            let id = read_id(&mut c)?;
            let (rev, v) = RootActorEnrollment::decode(value)?;
            if id != v.certificate_sha256 {
                return Err(CodecError::Inconsistent);
            }
            (rev, DirectoryRelativeValue::Actor(v))
        }
        34 => {
            let id = read_frame(&mut c, 1024)?;
            let (rev, v) = RootActorProcess::decode(value)?;
            if id != v.identity {
                return Err(CodecError::Inconsistent);
            }
            (rev, DirectoryRelativeValue::ActorProcess(v))
        }
        39 => {
            let (rev, v) = crate::root::scope::GroupScopeCapacity::decode(value)?;
            (rev, DirectoryRelativeValue::GroupCapacity(v))
        }
        40 => {
            let v = crate::root::genesis::RootGenesisHistory::decode(value)?;
            (v.revision()?, DirectoryRelativeValue::GenesisHistory(v))
        }
        42 => match crate::group::floor::advance::GroupRecoveryPending::decode(value)? {
            crate::group::floor::advance::GroupRecoveryPending::ScopeProvision(v) => (
                v.created.index,
                DirectoryRelativeValue::ScopeRecoveryPending(v),
            ),
            crate::group::floor::advance::GroupRecoveryPending::FloorAdvance(v) => (
                v.created.index,
                DirectoryRelativeValue::FloorAdvancePending(v),
            ),
        },
        44 => {
            let v = crate::group::floor::GroupRecoveryFloor::decode(value)?;
            (
                v.revision().index,
                DirectoryRelativeValue::GroupRecoveryFloor(v),
            )
        }
        50 => {
            let id = read_id(&mut c)?;
            let v = crate::scope::recovery::release::ScopeRecoveryQualified::decode(value)?;
            if v.route.scope_id != id {
                return Err(CodecError::Inconsistent);
            }
            (
                v.activated.index,
                DirectoryRelativeValue::ScopeRecoveryQualified(v),
            )
        }
        52 => {
            let id = read_id(&mut c)?;
            let v = crate::group::provision::GroupProvisionWitness::decode(value)?;
            if v.group_id() != id.as_slice() {
                return Err(CodecError::Inconsistent);
            }
            (
                v.revision().index,
                DirectoryRelativeValue::GroupProvision(v),
            )
        }
        _ => return Err(CodecError::Kind),
    };
    c.finish()?;
    Ok(DirectoryRelativeRecord {
        revision,
        scope_id: scope,
        value,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn root_actor_enrollment_exact_current_scope_role_and_process() {
        let r = route().binding().unwrap();
        let mut root = r.clone();
        root.scope_id = ROOT_DIRECTORY_SCOPE.to_vec();
        let mut registry = r.clone();
        registry.scope_id = crate::coordinator::COORDINATOR_REGISTRY_SCOPE.to_vec();
        let actor = RootActorEnrollment {
            qualified_worker_pool_id: None,
            cluster_incarnation: r.cluster_incarnation.clone(),
            certificate_sha256: [2; 32],
            role: RootActorRole::Coordinator,
            logical_id: "coordinator".into(),
            process_incarnation: "instance".into(),
            worker_admission_domain_id: None,
            root_authority_epoch: root.authority_epoch,
            registry_authority_epoch: registry.authority_epoch,
            active: true,
            allowed_scopes: vec![registry.scope_id.clone(), r.scope_id.clone()],
        };
        let bytes = actor.encode(3).unwrap();
        assert_eq!(
            RootActorEnrollment::decode(&bytes).unwrap(),
            (3, actor.clone())
        );
        assert!(actor.permits_coordinator_read(&root, &registry, &r, [2; 32]));
        assert!(!actor.permits_coordinator_read(&root, &registry, &r, [3; 32]));
        let mut stale = r.clone();
        stale.scope_id = b"other".to_vec();
        assert!(!actor.permits_coordinator_read(&root, &registry, &stale, [2; 32]));
        let mut revoked = actor.clone();
        revoked.active = false;
        assert!(!revoked.permits_coordinator_read(&root, &registry, &r, [2; 32]));
        let mut worker = actor.clone();
        worker.role = RootActorRole::Worker;
        assert!(worker.encode(3).is_err());
        worker.process_incarnation = "01234567-89ab-cdef-0123-456789abcdef".into();
        worker.worker_admission_domain_id = Some("abcdef01-2345-6789-abcd-ef0123456789".into());
        assert!(worker.encode(3).is_err());
        worker.allowed_scopes = vec![crate::worker::WORKER_REGISTRY_SCOPE.to_vec()];
        assert!(worker.encode(3).is_ok());
        assert!(!worker.permits_coordinator_read(&root, &registry, &r, [2; 32]));
        let key = actor_enrollment_key(1, [2; 32]).unwrap();
        assert!(validate_directory_relative_record(false, &key[9..], &bytes).is_ok());
        let wrong = actor_enrollment_key(1, [3; 32]).unwrap();
        assert!(validate_directory_relative_record(false, &wrong[9..], &bytes).is_err());
    }
    #[test]
    fn worker_self_read_requires_exact_active_worker_certificate_scope_route_and_epochs() {
        let mut root = route().binding().unwrap();
        root.scope_id = ROOT_DIRECTORY_SCOPE.to_vec();
        let mut target = route().binding().unwrap();
        target.scope_id = crate::worker::WORKER_REGISTRY_SCOPE.to_vec();
        let cert = [8; 32];
        let worker_id = "worker-a";
        let worker = RootActorEnrollment {
            qualified_worker_pool_id: None,
            cluster_incarnation: root.cluster_incarnation.clone(),
            certificate_sha256: cert,
            role: RootActorRole::Worker,
            logical_id: worker_id.into(),
            process_incarnation: "01234567-89ab-cdef-0123-456789abcdef".into(),
            worker_admission_domain_id: Some("abcdef01-2345-6789-abcd-ef0123456789".into()),
            root_authority_epoch: root.authority_epoch,
            registry_authority_epoch: target.authority_epoch,
            active: true,
            allowed_scopes: vec![target.scope_id.clone()],
        };
        assert!(worker.encode(3).is_ok());
        assert!(worker.permits_worker_self_read(&root, &target, cert, worker_id));
        let identity = worker.worker_identity().unwrap();
        assert_eq!(identity.worker_id, worker_id);
        assert_eq!(identity.incarnation_id, worker.process_incarnation);
        assert_eq!(
            Some(&identity.admission_domain_id),
            worker.worker_admission_domain_id.as_ref()
        );
        assert_eq!(
            RootActorProcess::worker_identity_key(7, &identity).unwrap(),
            RootActorProcess::for_actor(&worker)
                .unwrap()
                .key(7)
                .unwrap()
        );
        let mut wrong_role = worker.clone();
        wrong_role.role = RootActorRole::Coordinator;
        assert!(wrong_role.worker_identity().is_err());
        let mut wrong_process = worker.clone();
        wrong_process.process_incarnation.make_ascii_uppercase();
        assert!(wrong_process.worker_identity().is_err());
        let mut inactive = worker.clone();
        inactive.active = false;
        assert!(!inactive.permits_worker_self_read(&root, &target, cert, worker_id));
        assert_eq!(inactive.worker_identity().unwrap(), identity);
        let mut coordinator = worker.clone();
        coordinator.role = RootActorRole::Coordinator;
        coordinator.worker_admission_domain_id = None;
        assert!(!coordinator.permits_worker_self_read(&root, &target, cert, worker_id));
        assert!(!worker.permits_worker_self_read(&root, &target, [9; 32], worker_id));
        assert!(!worker.permits_worker_self_read(&root, &target, [0; 32], worker_id));
        assert!(!worker.permits_worker_self_read(&root, &target, cert, "worker-b"));
        let mut foreign_cluster = root.clone();
        foreign_cluster.cluster_incarnation = b"other".to_vec();
        assert!(!worker.permits_worker_self_read(&foreign_cluster, &target, cert, worker_id));
        let mut foreign_target_cluster = target.clone();
        foreign_target_cluster.cluster_incarnation = b"other".to_vec();
        assert!(!worker.permits_worker_self_read(&root, &foreign_target_cluster, cert, worker_id));
        let mut wrong_root_epoch = root.clone();
        wrong_root_epoch.authority_epoch += 1;
        assert!(!worker.permits_worker_self_read(&wrong_root_epoch, &target, cert, worker_id));
        let mut wrong_registry_epoch = target.clone();
        wrong_registry_epoch.authority_epoch += 1;
        assert!(!worker.permits_worker_self_read(&root, &wrong_registry_epoch, cert, worker_id));
        let mut wrong_scope = target.clone();
        wrong_scope.scope_id = crate::coordinator::COORDINATOR_REGISTRY_SCOPE.to_vec();
        assert!(!worker.permits_worker_self_read(&root, &wrong_scope, cert, worker_id));
        let mut wrong_root_scope = root.clone();
        wrong_root_scope.scope_id = crate::coordinator::COORDINATOR_REGISTRY_SCOPE.to_vec();
        assert!(!worker.permits_worker_self_read(&wrong_root_scope, &target, cert, worker_id));
        let mut widened = worker.clone();
        widened.allowed_scopes.push(ROOT_DIRECTORY_SCOPE.to_vec());
        widened.allowed_scopes.sort();
        assert!(!widened.permits_worker_self_read(&root, &target, cert, worker_id));
        let mut missing_domain = worker.clone();
        missing_domain.worker_admission_domain_id = None;
        assert!(!missing_domain.permits_worker_self_read(&root, &target, cert, worker_id));
        assert!(missing_domain.worker_identity().is_err());
    }
    fn g(id: u8) -> GroupDescriptor {
        let cluster = b"cluster".to_vec();
        let group = vec![id];
        GroupDescriptor {
            cluster_incarnation: cluster.clone(),
            group_id: group.clone(),
            replica_nodes: (0..3)
                .map(|node| ReplicaNode {
                    placement: GroupPlacementIdentity {
                        cluster_incarnation: cluster.clone(),
                        group_id: group.clone(),
                        node_id: node,
                        storage_generation: 1,
                    },
                    voter: true,
                    failure_domain: format!("zone-{node}"),
                    peer_endpoint: format!("node-{node}:7443"),
                    peer_certificate_sha256: [(node + 1) as u8; 32],
                    process_incarnation: format!("inc-{node}").into_bytes(),
                })
                .collect(),
            voter_configs: vec![vec![0, 1, 2]],
            membership_log_id: PersistedLogId {
                term: 0,
                node_id: 0,
                index: 0,
            },
            minimum_distinct_voter_domains: 3,
            capability_set: 7,
        }
    }
    fn route() -> ScopeRoute {
        ScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            stable_scope_id: b"tenant-scope".to_vec(),
            parent_id: None,
            coverage: CoverageRange::Bounded {
                lower: b"a".to_vec(),
                upper: b"z".to_vec(),
            },
            home_group_id: vec![1],
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 1,
            state: RouteState::Active,
            transfer_id: None,
        }
    }
    fn proof(g: &GroupDescriptor, index: u64) -> VerifiedCommitWitness {
        VerifiedCommitWitness {
            cluster_incarnation: g.cluster_incarnation.clone(),
            group_id: g.group_id.clone(),
            membership_log_id: g.membership_log_id,
            log_id: PersistedLogId {
                term: 2,
                node_id: 1,
                index,
            },
            record_digest: [1; 32],
        }
    }
    fn step(
        p: &DirectoryPlan,
        a: DirectoryAction,
        s: &GroupDescriptor,
        t: &GroupDescriptor,
    ) -> Result<DirectoryPlan, CodecError> {
        plan_directory(
            &p.route,
            Some(&p.transfer),
            &p.route.binding().unwrap(),
            s,
            t,
            &a,
            p.route.directory_revision + 1,
        )
    }
    #[test]
    fn no_double_active_complete_exact_transfer() {
        let s = g(1);
        let t = g(2);
        let r = route();
        let binding = r.binding().unwrap();
        let p = plan_directory(
            &r,
            None,
            &binding,
            &s,
            &t,
            &DirectoryAction::Prepare {
                transfer_id: b"transfer".to_vec(),
                target_group: vec![2],
                scope_graph_digest: [3; 32],
                required_capabilities: 3,
            },
            2,
        )
        .unwrap();
        assert!(p
            .route
            .permits_ordinary(&p.route.binding().unwrap())
            .unwrap());
        assert!(!p.route.permits_ordinary(&binding).unwrap());
        let mut copy = SnapshotWitness {
            base_revision: 10,
            base_sequence: 5,
            manifest_digest: [4; 32],
            semantic_digest: [5; 32],
            commit: proof(&s, 10),
        };
        copy.commit.record_digest = p
            .transfer
            .proof_digest(b"snapshot", &fields_snapshot(&copy))
            .unwrap();
        let mut wrong = p.route.clone();
        wrong.authority_epoch += 1;
        assert!(plan_directory(
            &wrong,
            Some(&p.transfer),
            &wrong.binding().unwrap(),
            &s,
            &t,
            &DirectoryAction::Copy(copy.clone()),
            3
        )
        .is_err());
        let mut wrong = p.route.clone();
        wrong.state = RouteState::Frozen;
        assert!(plan_directory(
            &wrong,
            Some(&p.transfer),
            &wrong.binding().unwrap(),
            &s,
            &t,
            &DirectoryAction::Copy(copy.clone()),
            3
        )
        .is_err());
        let mut wrong = p.route.clone();
        wrong.home_group_id = t.group_id.clone();
        assert!(plan_directory(
            &wrong,
            Some(&p.transfer),
            &wrong.binding().unwrap(),
            &s,
            &t,
            &DirectoryAction::Copy(copy.clone()),
            3
        )
        .is_err());
        let mut wrong_member = copy.clone();
        wrong_member.commit.membership_log_id = PersistedLogId {
            term: 0,
            node_id: 1,
            index: 0,
        };
        assert!(step(&p, DirectoryAction::Copy(wrong_member), &s, &t).is_err());
        let p = step(&p, DirectoryAction::Copy(copy), &s, &t).unwrap();
        let mut delta = DeltaWitness {
            previous_sequence: 5,
            last_sequence: 7,
            source_revision: 12,
            semantic_digest: [6; 32],
            transaction_group_digest: [7; 32],
            commit: proof(&s, 12),
        };
        delta.commit.record_digest = p
            .transfer
            .proof_digest(b"delta", &fields_delta(&delta))
            .unwrap();
        let mut gap = delta.clone();
        gap.previous_sequence = 4;
        assert!(step(&p, DirectoryAction::CatchUp(gap), &s, &t).is_err());
        let mut older = delta.clone();
        older.commit.log_id.term = 1;
        assert!(step(&p, DirectoryAction::CatchUp(older), &s, &t).is_err());
        let p = step(&p, DirectoryAction::CatchUp(delta), &s, &t).unwrap();
        let mut freeze = FreezeWitness {
            final_revision: 13,
            previous_sequence: 7,
            final_sequence: 7,
            tail_transaction_group_digest: None,
            semantic_digest: [8; 32],
            original_safety_digest: [9; 32],
            commit: proof(&s, 13),
        };
        freeze.commit.record_digest = p
            .transfer
            .proof_digest(b"freeze", &fields_freeze(&freeze))
            .unwrap();
        let mut missing = freeze.clone();
        missing.final_sequence = 8;
        missing.commit.record_digest = p
            .transfer
            .proof_digest(b"freeze", &fields_freeze(&missing))
            .unwrap();
        assert!(step(&p, DirectoryAction::Freeze(missing), &s, &t).is_err());
        let p = step(&p, DirectoryAction::Freeze(freeze), &s, &t).unwrap();
        assert!(!p
            .route
            .permits_ordinary(&p.route.binding().unwrap())
            .unwrap());
        assert!(step(&p, DirectoryAction::Switch, &s, &t).is_err());
        let mut install = InstallWitness {
            source_final_revision: 13,
            source_final_sequence: 7,
            semantic_digest: [8; 32],
            commit: proof(&t, 3),
        };
        install.commit.record_digest = p
            .transfer
            .proof_digest(b"install", &fields_install(&install))
            .unwrap();
        let mut wrong = install.clone();
        wrong.semantic_digest = [7; 32];
        assert!(step(&p, DirectoryAction::Install(wrong), &s, &t).is_err());
        let p = step(&p, DirectoryAction::Install(install), &s, &t).unwrap();
        let p = step(&p, DirectoryAction::Switch, &s, &t).unwrap();
        assert_eq!(p.route.home_group_id, vec![2]);
        assert_eq!(p.route.owner_epoch, 2);
        assert!(!p
            .route
            .permits_ordinary(&p.route.binding().unwrap())
            .unwrap());
        let mut activate = ActivationWitness {
            switched_directory_revision: p.route.directory_revision,
            installed_record_digest: p.transfer.install.as_ref().unwrap().commit.record_digest,
            commit: proof(&t, 4),
        };
        activate.commit.record_digest = p
            .transfer
            .proof_digest(b"activate", &fields_activation(&activate))
            .unwrap();
        let mut same = activate.clone();
        same.commit.log_id.index = 3;
        same.commit.log_id.node_id = 0;
        assert!(step(&p, DirectoryAction::Activate(same), &s, &t).is_err());
        let p = step(&p, DirectoryAction::Activate(activate), &s, &t).unwrap();
        assert!(p
            .route
            .permits_ordinary(&p.route.binding().unwrap())
            .unwrap());
        assert!(!p.route.permits_ordinary(&binding).unwrap());
        let mut retire = RetentionWitness {
            archive_and_history_digest: [1; 32],
            resolved_unknown_and_hold_digest: [2; 32],
            commit: proof(&s, 14),
        };
        retire.commit.record_digest = p
            .transfer
            .proof_digest(b"retire", &fields_retire(&retire))
            .unwrap();
        let p = step(&p, DirectoryAction::Retire(retire), &s, &t).unwrap();
        assert_eq!(p.transfer.status, TransferStatus::Retired);
        let bytes = p.transfer.encode(p.route.directory_revision).unwrap();
        assert_eq!(
            Transfer::decode(&bytes).unwrap(),
            (p.route.directory_revision, p.transfer.clone())
        );
        let key = transfer_key(1, &p.transfer.transfer_id).unwrap();
        assert_eq!(
            validate_directory_relative_record(false, &key[9..], &bytes)
                .unwrap()
                .revision,
            p.route.directory_revision
        );
        let mut invalid = p.transfer.clone();
        invalid.install = None;
        assert!(invalid.encode(p.route.directory_revision).is_err());
        let mut invalid = p.transfer.clone();
        invalid.activation.as_mut().unwrap().commit.log_id.term = 1;
        assert!(invalid.encode(p.route.directory_revision).is_err());
        // A correctly checksummed forged earlier target LogId must be rejected by decode.
        let mut payload = decode(
            Kind::DirectoryTransfer,
            &bytes,
            FEATURE_ROOT_DIRECTORY,
            MAX_DIRECTORY_TRANSFER_PAYLOAD,
        )
        .unwrap()
        .2
        .to_vec();
        let target = PersistedLogId {
            term: 2,
            node_id: 1,
            index: 4,
        };
        let mut needle = Vec::new();
        target.append_payload(&mut needle);
        let i = payload
            .windows(needle.len())
            .position(|w| w == needle)
            .unwrap();
        payload[i..i + 8].copy_from_slice(&1u64.to_be_bytes());
        let forged = encode(
            Kind::DirectoryTransfer,
            p.route.directory_revision,
            FEATURE_ROOT_DIRECTORY,
            &payload,
            MAX_DIRECTORY_TRANSFER_PAYLOAD,
        )
        .unwrap();
        assert!(Transfer::decode(&forged).is_err());
        assert_eq!(p.route.home_group_id, vec![2]);
        assert!(p
            .route
            .permits_ordinary(&p.route.binding().unwrap())
            .unwrap());
    }
    #[test]
    fn reject_wrong_group_cluster_scope_and_unqualified_placement() {
        let s = g(1);
        let mut t = g(2);
        let r = route();
        let expected = r.binding().unwrap();
        let a = DirectoryAction::Prepare {
            transfer_id: b"t".to_vec(),
            target_group: vec![2],
            scope_graph_digest: [1; 32],
            required_capabilities: 4,
        };
        t.replica_nodes[1].failure_domain = t.replica_nodes[0].failure_domain.clone();
        assert!(plan_directory(&r, None, &expected, &s, &t, &a, 2).is_err());
        let t = g(2);
        let mut stale = expected.clone();
        stale.directory_revision += 1;
        assert!(plan_directory(&r, None, &stale, &s, &t, &a, 2).is_err());
        let mut t = g(2);
        t.capability_set = 1;
        assert!(plan_directory(&r, None, &expected, &s, &t, &a, 2).is_err());
        let mut t = g(2);
        t.cluster_incarnation = b"foreign".to_vec();
        assert!(plan_directory(&r, None, &expected, &s, &t, &a, 2).is_err());
    }
    #[test]
    fn no_duplicate_peer_principal_or_endpoint_and_all_system_scopes_singleton() {
        let mut source = g(1);
        source.replica_nodes[1].peer_certificate_sha256 =
            source.replica_nodes[0].peer_certificate_sha256;
        assert!(source.validate().is_err());
        let mut source = g(1);
        source.replica_nodes[1].peer_endpoint = source.replica_nodes[0].peer_endpoint.clone();
        assert!(source.validate().is_err());
        for scope in [
            crate::worker::WORKER_REGISTRY_SCOPE,
            crate::coordinator::COORDINATOR_REGISTRY_SCOPE,
            ROOT_DIRECTORY_SCOPE,
            DATASET_CUSTODY_SCOPE,
            SECURITY_SOURCE_PUBLICATION_SCOPE,
        ] {
            let mut r = route();
            r.stable_scope_id = scope.to_vec();
            assert!(r.validate().is_err());
            r.coverage = CoverageRange::SingletonSystem;
            assert!(r.validate().is_ok());
        }
    }

    #[test]
    fn actual_canonical_root_group_and_scope_storage_identity() {
        let group = g(1);
        let value = group.encode(9).unwrap();
        assert_eq!(GroupDescriptor::decode(&value).unwrap(), (9, group.clone()));
        assert_eq!(
            group.membership_log_id,
            PersistedLogId {
                term: 0,
                node_id: 0,
                index: 0
            }
        );
        let changed = GroupDescriptor {
            membership_log_id: PersistedLogId {
                term: 0,
                node_id: 1,
                index: 0,
            },
            ..group.clone()
        };
        assert_ne!(changed.encode(9).unwrap(), value);
        assert_eq!(
            group.require_peer(0, 1, [1; 32]).unwrap().placement.node_id,
            0
        );
        assert!(group.require_peer(0, 2, [1; 32]).is_err());
        assert!(group.require_peer(0, 1, [2; 32]).is_err());
        let key = group_key(1, &group.group_id).unwrap();
        assert_eq!(
            validate_directory_relative_record(false, &key[9..], &value)
                .unwrap()
                .revision,
            9
        );
        let wrong = group_key(1, b"wrong").unwrap();
        assert!(validate_directory_relative_record(false, &wrong[9..], &value).is_err());
        let r = route();
        let bytes = r.encode().unwrap();
        assert_eq!(ScopeRoute::decode(&bytes).unwrap(), r);
        let key = scope_key(1, &r.stable_scope_id).unwrap();
        assert_eq!(
            validate_directory_relative_record(false, &key[9..], &bytes)
                .unwrap()
                .revision,
            1
        );
        assert!(validate_directory_relative_record(true, &key[9..], &bytes).is_err());
        let mut bad = bytes.clone();
        bad[30] ^= 1;
        assert!(ScopeRoute::decode(&bad).is_err());
    }

    #[test]
    fn deterministic_directory_budget_explicit_empty_and_bounded() {
        let budget = DirectoryBudget {
            max_groups: 32,
            max_scopes: 1024,
            max_transfers: 1024,
            max_actors: 1024,
            max_bytes: 1_000_000,
            groups: 0,
            scopes: 0,
            transfers: 0,
            actors: 0,
            bytes: 0,
            reserved_group_bytes: 0,
        };
        assert_eq!(
            budget.max_directory_records(),
            Some(63 + 1024 + 1024 + 2048)
        );
        assert_eq!(
            DirectoryBudget {
                max_groups: 1,
                ..budget.clone()
            }
            .max_directory_records(),
            Some(1 + 1024 + 1024 + 2048)
        );
        assert_eq!(
            DirectoryBudget {
                max_groups: 0,
                ..budget.clone()
            }
            .max_directory_records(),
            None
        );
        assert_eq!(
            DirectoryBudget {
                max_groups: u64::MAX,
                ..budget.clone()
            }
            .max_directory_records(),
            None
        );
        assert_eq!(
            DirectoryBudget {
                max_transfers: u64::MAX,
                ..budget.clone()
            }
            .max_directory_records(),
            None
        );
        assert_eq!(
            DirectoryBudget {
                max_actors: u64::MAX,
                ..budget.clone()
            }
            .max_directory_records(),
            None
        );
        let k = directory_budget_key(1).unwrap();
        let bytes = budget.encode(0).unwrap();
        assert!(
            matches!(validate_directory_relative_record(false,&k[9..],&bytes).unwrap().value,DirectoryRelativeValue::Budget(v) if v==budget)
        );
        let full = DirectoryBudget {
            groups: 1,
            scopes: 2,
            bytes: 512,
            ..budget.clone()
        };
        assert!(full.encode(0).is_err());
        assert_eq!(
            DirectoryBudget::decode(&full.encode(1).unwrap()).unwrap().1,
            full
        );
        assert!(DirectoryBudget {
            groups: 33,
            ..budget
        }
        .encode(1)
        .is_err());
    }

    #[test]
    fn full_joint_voter_sets_and_learners_preserved() {
        let mut group = g(1);
        let mut fourth = group.replica_nodes[2].clone();
        fourth.placement.node_id = 3;
        fourth.peer_endpoint = "node-3:7443".into();
        fourth.failure_domain = "zone-3".into();
        fourth.peer_certificate_sha256 = [4; 32];
        fourth.voter = false;
        group.replica_nodes.push(fourth);
        assert!(group.validate().is_ok());
        group.replica_nodes[3].voter = true;
        group.voter_configs = vec![vec![0, 1, 2], vec![0, 1, 3]];
        assert_eq!(
            GroupDescriptor::decode(&group.encode(8).unwrap())
                .unwrap()
                .1,
            group
        );
        let mut wrong = group.clone();
        wrong.voter_configs[1] = vec![0, 1, 2];
        assert!(wrong.validate().is_err());
        let mut wrong = group.clone();
        wrong.replica_nodes[3].voter = false;
        assert!(wrong.validate().is_err());
        let mut wrong = group.clone();
        wrong.replica_nodes[3].failure_domain = "zone-0".into();
        assert!(wrong.validate().is_err());
    }
}

pub fn scope_descriptor_max_encoded_bytes() -> Result<usize, CodecError> {
    crate::storage::max_encoded_envelope_bytes(MAX_DIRECTORY_SCOPE_PAYLOAD)
}
pub fn max_encoded_actor_bytes() -> Result<usize, CodecError> {
    crate::storage::max_encoded_envelope_bytes(16384)
}
pub fn max_encoded_actor_process_bytes() -> Result<usize, CodecError> {
    crate::storage::max_encoded_envelope_bytes(1024)
}

pub fn scope_range(generation: u64) -> Result<(Vec<u8>, Vec<u8>), CodecError> {
    let mut lo = crate::state::generation_prefix(generation)?;
    lo.extend([24, 1]);
    framed(&mut lo, ROOT_DIRECTORY_SCOPE)?;
    let hi = crate::state::prefix_upper_bound(&lo)?;
    Ok((lo, hi))
}

#[cfg(test)]
mod scoped_role_process_tests {
    use super::*;
    #[test]
    fn exact_shuffle_and_catalog_provider_process_no_scope_wildcard() {
        let mut identities = std::collections::BTreeSet::new();
        for (role, scope) in [
            (RootActorRole::Administrator, ROOT_DIRECTORY_SCOPE),
            (
                RootActorRole::AuthenticationIssuer,
                SECURITY_SOURCE_PUBLICATION_SCOPE,
            ),
        ] {
            let mut actor = RootActorEnrollment {
                qualified_worker_pool_id: None,
                cluster_incarnation: b"cluster".to_vec(),
                certificate_sha256: [13; 32],
                role,
                logical_id: "authority".into(),
                process_incarnation: "process".into(),
                worker_admission_domain_id: None,
                root_authority_epoch: 1,
                registry_authority_epoch: 1,
                active: true,
                allowed_scopes: vec![scope.to_vec()],
            };
            assert!(actor.encode(1).is_ok());
            actor.allowed_scopes.push(b"wildcard".to_vec());
            actor.allowed_scopes.sort();
            assert!(actor.encode(1).is_err());
        }

        for (role, scope) in [
            (RootActorRole::Shuffle, SHUFFLE_CUSTODY_SCOPE),
            (
                RootActorRole::CatalogConfigProvider,
                SECURITY_SOURCE_PUBLICATION_SCOPE,
            ),
            (
                RootActorRole::SemanticDefinitionProvider,
                SECURITY_SOURCE_PUBLICATION_SCOPE,
            ),
            (
                RootActorRole::QualityResultProvider,
                SECURITY_SOURCE_PUBLICATION_SCOPE,
            ),
            (RootActorRole::QueryJournalProvider, EXECUTION_OWNER_SCOPE),
            (RootActorRole::TaskWindow, EXECUTION_OWNER_SCOPE),
        ] {
            let original = RootActorEnrollment {
                qualified_worker_pool_id: None,
                cluster_incarnation: b"cluster".to_vec(),
                certificate_sha256: [13; 32],
                role,
                logical_id: "same-id".into(),
                process_incarnation: "same-process".into(),
                worker_admission_domain_id: None,
                root_authority_epoch: 1,
                registry_authority_epoch: 1,
                active: true,
                allowed_scopes: vec![scope.to_vec()],
            };
            let raw = original.encode(7).unwrap();
            assert_eq!(
                RootActorEnrollment::decode(&raw).unwrap(),
                (7, original.clone())
            );
            let index = RootActorProcess::for_actor(&original).unwrap();
            assert!(identities.insert(index.identity.clone()));
            assert_eq!(
                RootActorProcess::decode(&index.encode(7).unwrap()).unwrap(),
                (7, index.clone())
            );
            let key = index.key(2).unwrap();
            assert_eq!(
                validate_directory_relative_record(false, &key[9..], &index.encode(7).unwrap())
                    .unwrap()
                    .value,
                DirectoryRelativeValue::ActorProcess(index)
            );
            let mut foreign = original.clone();
            foreign.allowed_scopes = vec![ROOT_DIRECTORY_SCOPE.to_vec()];
            assert!(foreign.encode(7).is_err());
            let mut invalid = original;
            invalid.worker_admission_domain_id = Some("foreign".into());
            assert!(invalid.encode(7).is_err());
        }
    }
}

#[cfg(test)]
#[test]
fn worker_process_identity_lookup_has_no_certificate_input() {
    use crate::worker::{WorkerIdentity, WORKER_REGISTRY_SCOPE};
    let id = WorkerIdentity {
        worker_id: "worker".into(),
        incarnation_id: "00000000-0000-0000-0000-000000000001".into(),
        admission_domain_id: "00000000-0000-0000-0000-000000000002".into(),
    };
    let actor = RootActorEnrollment {
        qualified_worker_pool_id: None,
        cluster_incarnation: b"cluster".to_vec(),
        certificate_sha256: [1; 32],
        role: RootActorRole::Worker,
        logical_id: id.worker_id.clone(),
        process_incarnation: id.incarnation_id.clone(),
        worker_admission_domain_id: Some(id.admission_domain_id.clone()),
        root_authority_epoch: 1,
        registry_authority_epoch: 1,
        active: true,
        allowed_scopes: vec![WORKER_REGISTRY_SCOPE.to_vec()],
    };
    let index = RootActorProcess::for_actor(&actor).unwrap();
    assert_eq!(
        RootActorProcess::worker_identity_key(2, &id).unwrap(),
        index.key(2).unwrap()
    );
    let mut other = id.clone();
    other.incarnation_id = other.admission_domain_id.clone();
    assert_ne!(
        RootActorProcess::worker_identity_key(2, &other).unwrap(),
        index.key(2).unwrap()
    );
    other.incarnation_id = "invalid".into();
    assert!(RootActorProcess::worker_identity_key(2, &other).is_err());
}

/// Canonical immutable admin-qualified Worker pool identity. Preserve original
/// VARCHAR(255) Unicode scalar bound; compare bytes exactly, never normalize.
pub fn validate_qualified_worker_pool_id(value: Option<&str>) -> Result<(), CodecError> {
    if let Some(value) = value {
        if value.is_empty()
            || value.chars().count() > 255
            || value.len() > 1020
            || value.contains('\0')
            || value.chars().all(char::is_whitespace)
        {
            return Err(CodecError::Bounds);
        }
    }
    Ok(())
}
#[cfg(test)]
#[test]
fn qualified_worker_pool_exact_unicode_bound() {
    assert!(validate_qualified_worker_pool_id(None).is_ok());
    assert!(validate_qualified_worker_pool_id(Some("pool/生产-🟢")).is_ok());
    assert!(validate_qualified_worker_pool_id(Some(&"🟢".repeat(255))).is_ok());
    assert!(validate_qualified_worker_pool_id(Some(&"🟢".repeat(256))).is_err());
    for invalid in ["", " ", "\u{85}\u{a0}\u{3000}", "x\0y"] {
        assert!(validate_qualified_worker_pool_id(Some(invalid)).is_err());
    }
}

#[cfg(test)]
#[test]
fn root_worker_pool_is_immutable_role_identity_not_process_key() {
    use crate::worker::{WorkerIdentity, WORKER_REGISTRY_SCOPE};
    let id = WorkerIdentity {
        worker_id: "worker".into(),
        incarnation_id: "00000000-0000-0000-0000-000000000001".into(),
        admission_domain_id: "00000000-0000-0000-0000-000000000002".into(),
    };
    let mut actor = RootActorEnrollment {
        qualified_worker_pool_id: None,
        cluster_incarnation: b"cluster".to_vec(),
        certificate_sha256: [1; 32],
        role: RootActorRole::Worker,
        logical_id: id.worker_id.clone(),
        process_incarnation: id.incarnation_id.clone(),
        worker_admission_domain_id: Some(id.admission_domain_id.clone()),
        root_authority_epoch: 1,
        registry_authority_epoch: 1,
        active: true,
        allowed_scopes: vec![WORKER_REGISTRY_SCOPE.to_vec()],
    };
    let no_pool = actor.encode(1).unwrap();
    let original = RootActorProcess::for_actor(&actor).unwrap();
    actor.qualified_worker_pool_id = Some("pool/生产".into());
    let pooled = actor.encode(1).unwrap();
    assert_ne!(no_pool, pooled);
    assert_eq!(
        RootActorEnrollment::decode(&pooled).unwrap(),
        (1, actor.clone())
    );
    assert_eq!(RootActorProcess::for_actor(&actor).unwrap(), original);
    for pool in ["\u{001c}".to_owned(), "🟢".repeat(255)] {
        actor.qualified_worker_pool_id = Some(pool);
        assert_eq!(
            RootActorEnrollment::decode(&actor.encode(1).unwrap()).unwrap(),
            (1, actor.clone())
        );
    }
    actor.role = RootActorRole::Administrator;
    actor.worker_admission_domain_id = None;
    actor.allowed_scopes = vec![ROOT_DIRECTORY_SCOPE.to_vec()];
    assert!(actor.encode(1).is_err());
}
