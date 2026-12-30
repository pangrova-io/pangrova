//! Original pre-provider publication allocation and separately sealed
//! independent observer evidence. Only the selected original elected task/
//! stage producers can write these cells; a structural digest is not a grant.
use crate::{
    command::{InstantValue, MetaScopeRoute, framed, opaque, read_frame},
    index::Hash,
    source::acl::CurrentAcl,
    source::catalog::CatalogDescriptor,
    source::publication::{
        self as source, NativeAcceptedRoot, OriginalPublicationReservation, OriginalWriteJournal,
        SourceCell, SourceHead, SourceIdentity, WriteState,
    },
    state::AnchorState,
    storage::{CodecError, Cursor},
};
use sha2::{Digest, Sha256};
fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn nonzero(h: &Hash) -> Result<(), CodecError> {
    if h == &[0; 32] {
        Err(CodecError::Inconsistent)
    } else {
        Ok(())
    }
}
fn text(p: &mut Vec<u8>, v: &str) -> Result<(), CodecError> {
    crate::command::text(v)?;
    if v.contains('\0') || v.len() > 4096 {
        return Err(CodecError::Bounds);
    }
    framed(p, v.as_bytes())
}
fn read_text(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let s = String::from_utf8(read_frame(r, 4096)?).map_err(|_| CodecError::Utf8)?;
    text(&mut Vec::new(), &s)?;
    Ok(s)
}
fn digest(domain: &[u8], bytes: &[u8]) -> Hash {
    let mut h = Sha256::new();
    h.update(domain);
    h.update(bytes);
    h.finalize().into()
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalPublicationAllocation {
    pub source: SourceIdentity,
    pub execution_id: String,
    pub fingerprint: Hash,
    pub base_head_revision: u64,
    pub base_version: u64,
    pub base_rows: u64,
    pub base_schema_sha256: Hash,
    /// APPEND: original accepted root. GENESIS: original empty declaration commitment, never a pack.
    pub base_root_sha256: Hash,
    pub base_pack_sha256: Option<Hash>,
    pub base_data_objects: u64,
    pub base_data_bytes: u64,
    pub blob_field_id: Option<u32>,
    pub semantic_schema_sha256: Option<Hash>,
    pub exact_elected_journal_sha256: Hash,
    pub elected_cohort_sha256: Hash,
    pub elected_rows: u64,
    pub manifest_relative_path: String,
}
impl OriginalPublicationAllocation {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.source.append(p)?;
        text(p, &self.execution_id)?;
        nonzero(&self.fingerprint)?;
        if self.base_head_revision == 0
            || self.base_version >= i64::MAX as u64
            || self.base_rows > i64::MAX as u64
            || self.elected_rows == 0
            || self.elected_rows > 4096
            || self.manifest_relative_path
                != format!(
                    "_pangrova/prepared/{}.manifest",
                    source::hex(&self.fingerprint)
                )
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.fingerprint);
        p.extend(self.base_head_revision.to_be_bytes());
        p.extend(self.base_version.to_be_bytes());
        p.extend(self.base_rows.to_be_bytes());
        if self.base_version == 0 {
            if self.base_head_revision != 1
                || self.base_rows != 0
                || self.base_data_bytes != 0
                || self.base_data_objects != 0
                || self.base_pack_sha256.is_some()
                || self.semantic_schema_sha256.is_some()
                || self.blob_field_id.is_some()
            {
                return Err(CodecError::Inconsistent);
            }
        } else if self.base_data_objects == 0
            || self.base_data_objects > 4096 * 512
            || self.base_data_bytes == 0
            || self.base_pack_sha256.is_none()
            || self.semantic_schema_sha256.is_none()
            || !self.blob_field_id.is_some_and(|v| v <= i32::MAX as u32)
        {
            return Err(CodecError::Inconsistent);
        }
        for h in [
            Some(self.base_schema_sha256),
            Some(self.base_root_sha256),
            self.base_pack_sha256,
            self.semantic_schema_sha256,
            Some(self.exact_elected_journal_sha256),
            Some(self.elected_cohort_sha256),
        ]
        .into_iter()
        .flatten()
        {
            nonzero(&h)?;
            p.extend(h);
        }
        p.extend(self.elected_rows.to_be_bytes());
        p.extend(self.base_data_objects.to_be_bytes());
        p.extend(self.base_data_bytes.to_be_bytes());
        if let Some(field) = self.blob_field_id {
            p.extend(field.to_be_bytes());
        }
        text(p, &self.manifest_relative_path)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let source = SourceIdentity::read(r)?;
        let execution_id = read_text(r)?;
        let fingerprint = hash(r)?;
        let base_head_revision = r.u64()?;
        let base_version = r.u64()?;
        let v = Self {
            source,
            execution_id,
            fingerprint,
            base_head_revision,
            base_version,
            base_rows: r.u64()?,
            base_schema_sha256: hash(r)?,
            base_root_sha256: hash(r)?,
            base_pack_sha256: (base_version > 0).then(|| hash(r)).transpose()?,
            semantic_schema_sha256: (base_version > 0).then(|| hash(r)).transpose()?,
            exact_elected_journal_sha256: hash(r)?,
            elected_cohort_sha256: hash(r)?,
            elected_rows: r.u64()?,
            base_data_objects: r.u64()?,
            base_data_bytes: r.u64()?,
            blob_field_id: (base_version > 0).then(|| r.u32()).transpose()?,
            manifest_relative_path: read_text(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut bytes = Vec::new();
        self.append(&mut bytes)?;
        Ok(digest(
            b"PANGROVA-META-ORIGINAL-SOURCE-ALLOCATION-V17\0",
            &bytes,
        ))
    }
    pub fn new(head: &SourceHead, journal: &OriginalWriteJournal) -> Result<Self, CodecError> {
        Self::from_original(head, journal, None)
    }
    pub fn from_original(
        head: &SourceHead,
        journal: &OriginalWriteJournal,
        empty_declaration: Option<Hash>,
    ) -> Result<Self, CodecError> {
        if head.source != journal.source
            || journal.state != WriteState::Pending
            || journal.finalization.is_some()
            || journal.source_hold_sha256.is_some()
            || journal.source_hold_released
        {
            return Err(CodecError::Inconsistent);
        }
        let base = head.accepted.as_ref();
        let base_root = match (base, empty_declaration) {
            (Some(base), None) if head.version > 0 && head.ordinary.is_none() => {
                base.commitment(&head.source)?
            }
            (None, Some(hash))
                if head.version == 0
                    && head.ordinary.is_none()
                    && head.head_revision == 1
                    && head.rows == 0 =>
            {
                hash
            }
            _ => return Err(CodecError::Inconsistent),
        };
        let v = Self {
            source: head.source.clone(),
            execution_id: journal.execution_id.clone(),
            fingerprint: journal.fingerprint,
            base_head_revision: head.head_revision,
            base_version: head.version,
            base_rows: head.rows,
            base_schema_sha256: head.schema_sha256,
            base_root_sha256: base_root,
            base_pack_sha256: base.map(|p| p.extent_pack.content_sha256),
            base_data_objects: base.map_or(0, |p| p.extent_member_count),
            base_data_bytes: base.map_or(0, |p| p.extent_data_bytes),
            blob_field_id: base.map(|p| p.blob_field_id),
            semantic_schema_sha256: base.map(|p| p.semantic_schema_sha256),
            exact_elected_journal_sha256: journal.commitment()?,
            elected_cohort_sha256: journal.elected_cohort_sha256,
            elected_rows: journal.elected_rows,
            manifest_relative_path: format!(
                "_pangrova/prepared/{}.manifest",
                source::hex(&journal.fingerprint)
            ),
        };
        v.commitment()?;
        Ok(v)
    }
}
/// Positively verified original independent stage observation, stored only
/// by the actual original stage lifecycle after START/ACK/VERIFY + drain and
/// exact elected producer/independent observer proofs. The model contains no
/// object bytes or extra authority; no caller can seal merely by supplying it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalQualifiedStageSeal {
    pub allocation_sha256: Hash,
    pub source: SourceIdentity,
    pub execution_id: String,
    pub fingerprint: Hash,
    pub candidate: NativeAcceptedRoot,
    pub elected_objects_sha256: Hash,
    pub original_preparation_sha256: Hash,
    pub delta_rows: u64,
    pub delta_data_objects: u64,
    pub delta_data_bytes: u64,
    pub original_stage_request_sha256: Hash,
    pub original_verified_retirement_sha256: Hash,
    pub original_candidate_observation_sha256: Hash,
    pub producer_worker_id: String,
    pub observer_worker_id: String,
}
impl OriginalQualifiedStageSeal {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.source.append(p)?;
        text(p, &self.execution_id)?;
        text(p, &self.producer_worker_id)?;
        text(p, &self.observer_worker_id)?;
        if self.producer_worker_id == self.observer_worker_id
            || self.candidate.membership_id != self.fingerprint
            || self.delta_rows == 0
            || self.delta_rows > 4096
            || self.delta_data_objects == 0
            || self.delta_data_objects > 256
            || self.delta_data_bytes == 0
            || self.delta_data_bytes > 256 * 1024 * 1024
        {
            return Err(CodecError::Inconsistent);
        }
        for h in [
            &self.allocation_sha256,
            &self.fingerprint,
            &self.elected_objects_sha256,
            &self.original_preparation_sha256,
            &self.original_stage_request_sha256,
            &self.original_verified_retirement_sha256,
            &self.original_candidate_observation_sha256,
        ] {
            nonzero(h)?;
            p.extend(h);
        }
        p.extend(self.delta_rows.to_be_bytes());
        p.extend(self.delta_data_objects.to_be_bytes());
        p.extend(self.delta_data_bytes.to_be_bytes());
        self.candidate.append(p, &self.source)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let source = SourceIdentity::read(r)?;
        let execution_id = read_text(r)?;
        let producer_worker_id = read_text(r)?;
        let observer_worker_id = read_text(r)?;
        let allocation_sha256 = hash(r)?;
        let fingerprint = hash(r)?;
        let elected_objects_sha256 = hash(r)?;
        let original_preparation_sha256 = hash(r)?;
        let original_stage_request_sha256 = hash(r)?;
        let original_verified_retirement_sha256 = hash(r)?;
        let original_candidate_observation_sha256 = hash(r)?;
        let delta_rows = r.u64()?;
        let delta_data_objects = r.u64()?;
        let delta_data_bytes = r.u64()?;
        let candidate = NativeAcceptedRoot::read(r, &source)?;
        let v = Self {
            source,
            execution_id,
            fingerprint,
            producer_worker_id,
            observer_worker_id,
            allocation_sha256,
            candidate,
            elected_objects_sha256,
            delta_rows,
            delta_data_objects,
            delta_data_bytes,
            original_preparation_sha256,
            original_stage_request_sha256,
            original_verified_retirement_sha256,
            original_candidate_observation_sha256,
        };
        v.commitment()?;
        Ok(v)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut bytes = Vec::new();
        self.append(&mut bytes)?;
        Ok(digest(
            b"PANGROVA-META-ORIGINAL-QUALIFIED-STAGE-SEAL-V17\0",
            &bytes,
        ))
    }
    pub fn prepare(
        &self,
        allocation: &OriginalPublicationAllocation,
    ) -> Result<OriginalPublicationReservation, CodecError> {
        if self.allocation_sha256 != allocation.commitment()?
            || self.delta_rows != allocation.elected_rows
            || self.source != allocation.source
            || self.execution_id != allocation.execution_id
            || self.fingerprint != allocation.fingerprint
            || self.candidate.version
                != allocation
                    .base_version
                    .checked_add(1)
                    .ok_or(CodecError::Bounds)?
            || allocation.base_rows.checked_add(self.delta_rows) != Some(self.candidate.rows)
            || self.candidate.schema_sha256 != allocation.base_schema_sha256
            || allocation
                .semantic_schema_sha256
                .is_some_and(|s| self.candidate.semantic_schema_sha256 != s)
            || allocation
                .blob_field_id
                .is_some_and(|f| self.candidate.blob_field_id != f)
            || self.candidate.parent_pack_sha256 != allocation.base_pack_sha256
            || allocation
                .base_data_objects
                .checked_add(self.delta_data_objects)
                != Some(self.candidate.extent_member_count)
            || allocation
                .base_data_bytes
                .checked_add(self.delta_data_bytes)
                != Some(self.candidate.extent_data_bytes)
            || self.candidate.manifest_relative_path != allocation.manifest_relative_path
        {
            return Err(CodecError::Inconsistent);
        }
        let prepared = OriginalPublicationReservation {
            source: allocation.source.clone(),
            execution_id: allocation.execution_id.clone(),
            fingerprint: allocation.fingerprint,
            base_head_revision: allocation.base_head_revision,
            base_version: allocation.base_version,
            candidate: self.candidate.clone(),
            original_allocation_sha256: allocation.commitment()?,
            seal_receipt_sha256: self.commitment()?,
            elected_objects_sha256: self.elected_objects_sha256,
            original_preparation_sha256: self.original_preparation_sha256,
            original_source_hold_sha256: None,
            state: WriteState::Pending,
        };
        prepared.append(&mut Vec::new())?;
        Ok(prepared)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SourcePrepareAction {
    Allocate,
    Seal { selected_stage_sha256: Hash },
    SealGenesisObservation { original_response: Vec<u8> },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourcePrepareIntent {
    pub source: SourceIdentity,
    pub execution_scope_id: Vec<u8>,
    pub execution_id: String,
    pub principal: String,
    pub owner_id: String,
    pub owner_incarnation: String,
    pub fence: i64,
    pub coordinator_certificate_sha256: Hash,
    pub coordinator_enrollment_revision: u64,
    pub fingerprint: Hash,
    pub expected_base_head_revision: u64,
    pub expected_base_version: u64,
    pub exact_elected_journal_sha256: Hash,
    pub action: SourcePrepareAction,
}
impl SourcePrepareIntent {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.source.append(p)?;
        opaque(&self.execution_scope_id)?;
        if self.execution_scope_id != crate::root::directory::EXECUTION_OWNER_SCOPE
            || crate::state::execution_owner_scope(&self.execution_id)?
                != crate::root::directory::EXECUTION_OWNER_SCOPE
        {
            return Err(CodecError::Inconsistent);
        }
        framed(p, &self.execution_scope_id)?;
        for s in [
            &self.execution_id,
            &self.principal,
            &self.owner_id,
            &self.owner_incarnation,
        ] {
            text(p, s)?;
        }
        if self.fence <= 0
            || self.coordinator_enrollment_revision == 0
            || self.expected_base_head_revision == 0
            || self.expected_base_version == 0 && self.expected_base_head_revision != 1
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.fence.to_be_bytes());
        p.extend(self.coordinator_enrollment_revision.to_be_bytes());
        for h in [
            &self.coordinator_certificate_sha256,
            &self.fingerprint,
            &self.exact_elected_journal_sha256,
        ] {
            nonzero(h)?;
            p.extend(h);
        }
        p.extend(self.expected_base_head_revision.to_be_bytes());
        p.extend(self.expected_base_version.to_be_bytes());
        match &self.action {
            SourcePrepareAction::Allocate => p.push(1),
            SourcePrepareAction::SealGenesisObservation { original_response } => {
                if self.expected_base_version.checked_add(1)!=Some(self.expected_base_head_revision)
                    || original_response.is_empty()
                    || original_response.len() > 1024
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(3);
                p.extend((original_response.len() as u16).to_be_bytes());
                p.extend(original_response);
            }
            SourcePrepareAction::Seal {
                selected_stage_sha256,
            } => {
                nonzero(selected_stage_sha256)?;
                p.push(2);
                p.extend(selected_stage_sha256);
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            source: SourceIdentity::read(r)?,
            execution_scope_id: read_frame(r, 128)?,
            execution_id: read_text(r)?,
            principal: read_text(r)?,
            owner_id: read_text(r)?,
            owner_incarnation: read_text(r)?,
            fence: r.u64()? as i64,
            coordinator_enrollment_revision: r.u64()?,
            coordinator_certificate_sha256: hash(r)?,
            fingerprint: hash(r)?,
            exact_elected_journal_sha256: hash(r)?,
            expected_base_head_revision: r.u64()?,
            expected_base_version: r.u64()?,
            action: match r.u8()? {
                1 => SourcePrepareAction::Allocate,
                3 => {
                    let n = usize::from(r.u16()?);
                    if n == 0 || n > 1024 {
                        return Err(CodecError::Bounds);
                    }
                    SourcePrepareAction::SealGenesisObservation {
                        original_response: r.take(n)?.to_vec(),
                    }
                }
                2 => SourcePrepareAction::Seal {
                    selected_stage_sha256: hash(r)?,
                },
                _ => return Err(CodecError::Kind),
            },
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        self.append(&mut Vec::new())?;
        let mut p = Vec::new();
        framed(&mut p, self.execution_id.as_bytes())?;
        p.extend(self.fingerprint);
        p.push(match &self.action {
            SourcePrepareAction::Allocate => 1,
            SourcePrepareAction::Seal { .. } => 2,
            SourcePrepareAction::SealGenesisObservation { .. } => 3,
        });
        Ok(digest(b"PANGROVA-META-ORIGINAL-SOURCE-PREPARATION-OP-V17\0", &p).to_vec())
    }
}
/// Facts must be pinned by actual source scope ApplyCore. No network IO, no
/// alternate metadata authority. Seal comes from the original selected
/// independently verified stage record, not the request.
pub struct CurrentSourcePrepare<'a> {
    pub observed_genesis_stage: Option<&'a crate::source::stage::state::SourceStageState>,
    pub empty_declaration: Option<Hash>,
    pub route: &'a MetaScopeRoute,
    pub execution_route: &'a MetaScopeRoute,
    pub effective_at: InstantValue,
    pub acl: CurrentAcl<'a>,
    pub anchor: &'a AnchorState,
    pub catalog: &'a CatalogDescriptor,
    pub head: &'a SourceHead,
    pub journal: &'a OriginalWriteJournal,
    pub allocation: Option<&'a OriginalPublicationAllocation>,
    pub sealed: Option<&'a OriginalPublicationReservation>,
    pub selected_stage: Option<&'a OriginalQualifiedStageSeal>,
    pub coordinator_certificate_sha256: Hash,
    pub coordinator_enrollment_revision: u64,
}
impl SourcePrepareIntent {
    pub fn require(&self, current: &CurrentSourcePrepare<'_>) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        current
            .acl
            .require_insert(&self.principal, &self.source.table)?;
        current.catalog.require_lance_source(
            &self.source.table,
            &self.source.deployment_incarnation,
            self.source.deployment_revision,
            &self.source.dataset_uri,
        )?;
        current.route.validate()?;
        current.execution_route.validate()?;
        let a = &current.anchor.anchor;
        let h = current.head;
        let j = current.journal;
        if current.route.scope_id != crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE
            || current.execution_route.scope_id != self.execution_scope_id
            || current.execution_route.group_id != current.route.group_id
            || current.execution_route.cluster_incarnation != current.route.cluster_incarnation
            || current.coordinator_certificate_sha256 != self.coordinator_certificate_sha256
            || current.coordinator_enrollment_revision != self.coordinator_enrollment_revision
            || a.execution_id != self.execution_id
            || a.owner_id != self.owner_id
            || a.owner_incarnation != self.owner_incarnation
            || a.fencing_token != self.fence
            || current.effective_at < a.acquired_at
            || current.effective_at >= a.expires_at
            || h.source != self.source
            || j.source != self.source
            || j.execution_id != self.execution_id
            || j.principal != self.principal
            || j.owner_id != self.owner_id
            || j.owner_incarnation != self.owner_incarnation
            || j.fence != self.fence
            || j.fingerprint != self.fingerprint
            || j.commitment()? != self.exact_elected_journal_sha256
            || h.head_revision != self.expected_base_head_revision
            || h.version != self.expected_base_version
            || (h.version == 0) != current.empty_declaration.is_some()
            || current.allocation.is_some_and(|allocation| {
                current
                    .empty_declaration
                    .is_some_and(|d| d != allocation.base_root_sha256)
            })
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn selected_seal(
        &self,
        current: &CurrentSourcePrepare<'_>,
        allocation: &OriginalPublicationAllocation,
    ) -> Result<Hash, CodecError> {
        let stage = current.selected_stage.ok_or(CodecError::Inconsistent)?;
        let commitment = stage.commitment()?;
        match &self.action {
            SourcePrepareAction::Seal {
                selected_stage_sha256,
            } if *selected_stage_sha256 == commitment => Ok(commitment),
            SourcePrepareAction::SealGenesisObservation { original_response }
                if (allocation.base_version == 0 && current.empty_declaration.is_some()) || (allocation.base_version>0 && current.observed_genesis_stage.is_some()) =>
            {
                let owner = current
                    .observed_genesis_stage
                    .ok_or(CodecError::Inconsistent)?;
                if owner.fingerprint != allocation.fingerprint
                    || owner.phase() != 6
                    || owner.observed_seal_sha256 != Some(commitment)
                    || owner.issue.allocation_sha256 != allocation.commitment()?
                {
                    return Err(CodecError::Inconsistent);
                }
                let observer = owner.observer.as_ref().ok_or(CodecError::Inconsistent)?;
                let terminal = owner.terminal.as_deref().ok_or(CodecError::Inconsistent)?;
                let proof = crate::source::stage::observation::original_observation_digest(
                    allocation,
                    observer,
                    &stage.candidate,
                    terminal,
                    original_response,
                )?;
                if proof != stage.original_candidate_observation_sha256 {
                    return Err(CodecError::Inconsistent);
                }
                Ok(commitment)
            }
            _ => Err(CodecError::Inconsistent),
        }
    }
    pub fn plan(&self, current: &CurrentSourcePrepare<'_>) -> Result<SourceCell, CodecError> {
        self.require(current)?;
        let allocation = OriginalPublicationAllocation::from_original(
            current.head,
            current.journal,
            current.empty_declaration,
        )?;
        match &self.action {
            SourcePrepareAction::Allocate
                if current.allocation.is_none()
                    && current.sealed.is_none()
                    && current.selected_stage.is_none() =>
            {
                Ok(SourceCell::Allocated(allocation))
            }
            SourcePrepareAction::Seal { .. }
            | SourcePrepareAction::SealGenesisObservation { .. } => {
                if current.allocation != Some(&allocation) || current.sealed.is_some() {
                    return Err(CodecError::Inconsistent);
                }
                let stage = current.selected_stage.ok_or(CodecError::Inconsistent)?;
                self.selected_seal(current, &allocation)?;
                Ok(SourceCell::Reservation(stage.prepare(&allocation)?))
            }
            _ => Err(CodecError::Inconsistent),
        }
    }
}
