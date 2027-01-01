//! Exact original physical source write task issuance and election. The
//! large network TaskRequest and Worker fragment remain immutable I frames;
//! their typed verified identities, not a second payload roster, enter Meta.
use crate::{
    command::{framed, opaque, read_frame, text, InstantValue},
    index::Hash,
    object::{ImmutableObjectRef, ImmutableObjectTarget},
    source::input::{
        ElectedWinnerSummary, FrameTransferPhase, OriginalElectedCohort, MAX_INPUT_FRAME_BYTES,
    },
    source::publication::{SourceHead, SourceIdentity},
    source::stage::{CurrentStageWorker, SignedSourceQualification, StageWorker},
    storage::{CodecError, Cursor},
};
use meta_common::digest::sha256 as sha;
use sha2::{Digest, Sha256};

fn nz(h: &Hash) -> Result<(), CodecError> {
    if h == &[0; 32] {
        Err(CodecError::Inconsistent)
    } else {
        Ok(())
    }
}
fn h(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn st(p: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    text(s)?;
    if s.len() > 4096 || s.contains('\0') {
        return Err(CodecError::Bounds);
    }
    framed(p, s.as_bytes())
}
fn rs(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let s = String::from_utf8(read_frame(r, 4096)?).map_err(|_| CodecError::Utf8)?;
    st(&mut Vec::new(), &s)?;
    Ok(s)
}
pub const MAX_WINNER_FRAME_BYTES: u64 = 4 * 1024 * 1024;

pub mod frames;
pub mod retained;

/// Inputs to the dedicated Worker terminal preflight, never replicated raw.
pub struct OriginalTaskFinishRequest {
    pub operation_id: Vec<u8>,
    pub execution_id: String,
    pub task_id: String,
    pub absolute_deadline: InstantValue,
    pub report_sequence: u64,
    pub raw_request: Vec<u8>,
    pub raw_report: Vec<u8>,
    pub raw_winner: Vec<u8>,
    pub winner_frame: ImmutableObjectRef,
}
impl OriginalTaskFinishRequest {
    pub fn validate_selector(&self) -> Result<(), CodecError> {
        st(&mut Vec::new(), &self.execution_id)?;
        st(&mut Vec::new(), &self.task_id)?;
        self.absolute_deadline.validate()?;
        self.winner_frame.validate(MAX_WINNER_FRAME_BYTES)?;
        if self.operation_id.len() != 32
            || self.operation_id.iter().all(|b| *b == 0)
            || self.report_sequence == 0
            || self.raw_request.is_empty()
            || self.raw_request.len() as u64 > MAX_INPUT_FRAME_BYTES
            || self.raw_report.is_empty()
            || self.raw_report.len() > 64 * 1024
            || self.raw_winner.is_empty()
            || self.raw_winner.len() as u64 > MAX_WINNER_FRAME_BYTES
            || self.winner_frame.size_bytes != self.raw_winner.len() as i64
            || self.winner_frame.content_sha256 != sha(&self.raw_winner)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
/// The transport selects a different enrolled process for each input type.
pub enum OriginalTaskEvidence {
    Issued(OriginalTaskSelectionRequest),
    Finished(OriginalTaskFinishRequest),
    StageResult(crate::source::stage::result::OriginalStageResult),
    BlobReadControl(crate::source::lance::read_control::Advance),
}

/// Format discriminator on the SAME original task owner and partition journal.
/// The current Lance issuer cannot authorize a native task or a synthetic SourceIdentity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OriginalTaskSource {
    Lance(SourceIdentity),
    /// Explicit CREATE writer following an original empty managed declaration, not APPEND.
    LanceGenesis(SourceIdentity),
    /// A positive APPEND whose single input was planned by the original held SQL reader's Worker.
    LanceRetainedMedia(Box<retained::Media>),
    /// One pinned Stage FILE from a separate original table.
    LanceRetainedFile { input: Hash, target: Box<SourceIdentity> },
    ManagedNative {
        format: crate::managed::format::ManagedFormat,
        identity: Box<crate::managed::format::ManagedFormatIdentity>,
        head_sha256: Hash,
        declaration_sha256: Hash,
    },
}
// Native-only identity is independently decoded on its own bounded heap.
#[inline(never)]
fn read_managed_task_identity(
    r: &mut Cursor<'_>,
) -> Result<Box<crate::managed::format::ManagedFormatIdentity>, CodecError> {
    Ok(Box::new(
        crate::managed::format::ManagedFormatIdentity::read(r)?,
    ))
}
impl OriginalTaskSource {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Lance(v) => {
                p.push(1);
                v.append(p)
            }
            Self::LanceGenesis(v) => {
                p.push(3);
                v.append(p)
            }
            Self::LanceRetainedMedia(v) => {
                p.push(4);
                v.append(p)
            }
            Self::LanceRetainedFile { input, target } => {
                nz(input)?;
                p.push(5);
                p.extend(input);
                target.append(p)
            }
            Self::ManagedNative {
                format,
                identity,
                head_sha256,
                declaration_sha256,
            } => {
                p.push(2);
                p.push(match format {
                    crate::managed::format::ManagedFormat::Iceberg => 1,
                    crate::managed::format::ManagedFormat::Paimon => 2,
                });
                identity.append(p)?;
                nz(head_sha256)?;
                nz(declaration_sha256)?;
                p.extend(head_sha256);
                p.extend(declaration_sha256);
                Ok(())
            }
        }
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = match r.u8()? {
            1 => Self::Lance(SourceIdentity::read(r)?),
            3 => Self::LanceGenesis(SourceIdentity::read(r)?),
            5 => Self::LanceRetainedFile { input: h(r)?, target: Box::new(SourceIdentity::read(r)?) },
            4 => Self::LanceRetainedMedia(Box::new(retained::Media::read(r)?)),
            2 => {
                let format = match r.u8()? {
                    1 => crate::managed::format::ManagedFormat::Iceberg,
                    2 => crate::managed::format::ManagedFormat::Paimon,
                    _ => return Err(CodecError::Kind),
                };
                Self::ManagedNative {
                    format,
                    identity: read_managed_task_identity(r)?,
                    head_sha256: h(r)?,
                    declaration_sha256: h(r)?,
                }
            }
            _ => return Err(CodecError::Kind),
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn lance(&self) -> Result<&SourceIdentity, CodecError> {
        match self {
            Self::Lance(v) | Self::LanceGenesis(v) => Ok(v),
            Self::LanceRetainedMedia(v) => Ok(&v.source),
            Self::LanceRetainedFile { target, .. } => Ok(target),
            _ => Err(CodecError::Kind),
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalTaskOwner {
    pub source: OriginalTaskSource,
    pub execution_scope: Vec<u8>,
    pub execution: String,
    pub principal: String,
    pub owner: String,
    pub owner_incarnation: String,
    pub fence: i64,
    pub coordinator_certificate_sha256: Hash,
    pub coordinator_enrollment_revision: u64,
    pub query_admission_sha256: Hash,
    pub authorization_receipt_sha256: Hash,
    pub base_head_revision: u64,
    pub base_version: u64,
    pub base_schema_sha256: Hash,
}
impl OriginalTaskOwner {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.source.append(p)?;
        opaque(&self.execution_scope)?;
        if self.execution_scope != crate::root::directory::EXECUTION_OWNER_SCOPE
            || crate::state::execution_owner_scope(&self.execution)?
                != crate::root::directory::EXECUTION_OWNER_SCOPE
        {
            return Err(CodecError::Inconsistent);
        }
        framed(p, &self.execution_scope)?;
        for s in [
            &self.execution,
            &self.principal,
            &self.owner,
            &self.owner_incarnation,
        ] {
            st(p, s)?;
        }
        if self.fence <= 0
            || self.coordinator_enrollment_revision == 0
            || self.base_head_revision == 0
            || matches!(self.source, OriginalTaskSource::Lance(_) | OriginalTaskSource::LanceRetainedMedia(_) | OriginalTaskSource::LanceRetainedFile { .. }) && self.base_version == 0
            || matches!(self.source, OriginalTaskSource::LanceGenesis(_))
                && (self.base_version != 0 || self.base_head_revision != 1)
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.fence.to_be_bytes());
        p.extend(self.coordinator_enrollment_revision.to_be_bytes());
        p.extend(self.base_head_revision.to_be_bytes());
        p.extend(self.base_version.to_be_bytes());
        for h in [
            &self.coordinator_certificate_sha256,
            &self.query_admission_sha256,
            &self.authorization_receipt_sha256,
            &self.base_schema_sha256,
        ] {
            nz(h)?;
            p.extend(h);
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let source = OriginalTaskSource::read(r)?;
        let execution_scope = read_frame(r, 128)?;
        let execution = rs(r)?;
        let principal = rs(r)?;
        let owner = rs(r)?;
        let owner_incarnation = rs(r)?;
        let fence = r.u64()? as i64;
        let coordinator_enrollment_revision = r.u64()?;
        let base_head_revision = r.u64()?;
        let base_version = r.u64()?;
        let coordinator_certificate_sha256 = h(r)?;
        let query_admission_sha256 = h(r)?;
        let authorization_receipt_sha256 = h(r)?;
        let base_schema_sha256 = h(r)?;
        let v = Self {
            source,
            execution_scope,
            execution,
            principal,
            owner,
            owner_incarnation,
            fence,
            coordinator_certificate_sha256,
            coordinator_enrollment_revision,
            query_admission_sha256,
            authorization_receipt_sha256,
            base_head_revision,
            base_version,
            base_schema_sha256,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-ORIGINAL-SOURCE-TASK-OWNER-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(sha(&p))
    }
    pub fn require_head(&self, head: &SourceHead) -> Result<(), CodecError> {
        if self.source.lance()? != &head.source
            || self.base_head_revision != head.head_revision
            || self.base_version != head.version
            || self.base_schema_sha256 != head.schema_sha256
            || head.ordinary.is_some()
            || matches!(self.source, OriginalTaskSource::Lance(_) | OriginalTaskSource::LanceRetainedMedia(_) | OriginalTaskSource::LanceRetainedFile { .. }) && head.accepted.is_none()
            || matches!(self.source, OriginalTaskSource::LanceGenesis(_))
                && (head.accepted.is_some()
                    || head.rows != 0
                    || head.version != 0
                    || head.head_revision != 1)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    /// Exact pointer/declaration comparison; verified SDK/schema arguments
    /// must come from the actual selected Native read proof, never caller wire.
    pub fn require_native_head(
        &self,
        head: &crate::managed::format::ManagedFormatHead,
        verified_schema: Hash,
        verified_declaration: Hash,
    ) -> Result<(), CodecError> {
        self.commitment()?;
        let OriginalTaskSource::ManagedNative {
            format,
            identity,
            head_sha256,
            declaration_sha256,
        } = &self.source
        else {
            return Err(CodecError::Kind);
        };
        if *format != head.format()
            || identity.as_ref() != head.identity()
            || *head_sha256 != head.commitment()?
            || self.base_head_revision != head.revision()
            || self.base_schema_sha256 != verified_schema
            || *declaration_sha256 != verified_declaration
        {
            return Err(CodecError::Inconsistent);
        }
        match head {
            crate::managed::format::ManagedFormatHead::Iceberg(v) => {
                if verified_declaration != v.declaration_sha256
                    || self.base_version != v.accepted.as_ref().map_or(0, |a| a.snapshot_id)
                {
                    return Err(CodecError::Inconsistent);
                }
            }
            crate::managed::format::ManagedFormatHead::Paimon(v) => {
                if verified_schema != v.schema_fingerprint || self.base_version != v.snapshot_id {
                    return Err(CodecError::Inconsistent);
                }
            }
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalSourceTaskPlan {
    pub authority: OriginalTaskOwner,
    pub logical_allocation_sha256: Hash,
    pub original_write_binding: ImmutableObjectRef,
    pub partitions: Vec<(i32, i32)>,
}
impl std::ops::Deref for OriginalSourceTaskPlan {
    type Target = OriginalTaskOwner;
    fn deref(&self) -> &Self::Target {
        &self.authority
    }
}
impl OriginalSourceTaskPlan {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.authority.append(p)?;
        nz(&self.logical_allocation_sha256)?;
        p.extend(self.logical_allocation_sha256);
        if self.partitions.is_empty() || self.partitions.len() > 256 {
            return Err(CodecError::Bounds);
        }
        if matches!(self.source, OriginalTaskSource::LanceRetainedFile { .. })
            && self.partitions.as_slice() != [(0, 0)] {
            return Err(CodecError::Inconsistent);
        }
        self.original_write_binding
            .append(p, MAX_INPUT_FRAME_BYTES)?;
        p.extend((self.partitions.len() as u16).to_be_bytes());
        let mut last = None;
        for &(s, n) in &self.partitions {
            if s < 0 || n < 0 || last.is_some_and(|v| v >= (s, n)) {
                return Err(CodecError::Inconsistent);
            }
            p.extend(s.to_be_bytes());
            p.extend(n.to_be_bytes());
            last = Some((s, n));
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let authority = OriginalTaskOwner::read(r)?;
        let logical_allocation_sha256 = h(r)?;
        let original_write_binding = ImmutableObjectRef::read(r, MAX_INPUT_FRAME_BYTES)?;
        let n = r.u16()? as usize;
        if n == 0 || n > 256 {
            return Err(CodecError::Bounds);
        }
        let mut partitions = Vec::with_capacity(n);
        for _ in 0..n {
            partitions.push((r.u32()? as i32, r.u32()? as i32));
        }
        let v = Self {
            authority,
            logical_allocation_sha256,
            original_write_binding,
            partitions,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-ORIGINAL-SOURCE-TASK-PLAN-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(sha(&p))
    }
}

/// Externally supplied exact original task selection request for the typed
/// SourceAuthority registration RPC. Raw request/seal/write-binding bytes are
/// verified against these bounded immutable references and current source state.
#[derive(Clone, Debug)]
pub struct OriginalTaskSelectionRequest {
    pub operation_id: Vec<u8>,
    pub execution_id: String,
    pub task_id: String,
    pub worker_id: String,
    pub raw_request: Vec<u8>,
    pub raw_seal: Vec<u8>,
    pub raw_write_binding: Vec<u8>,
    pub write_binding_frame: ImmutableObjectRef,
    pub request_frame: ImmutableObjectRef,
    pub authorization_receipt_sha256: Hash,
    pub partitions: Vec<(i32, i32)>,
}
impl OriginalTaskSelectionRequest {
    pub fn validate_selector(&self) -> Result<(), CodecError> {
        opaque(&self.operation_id)?;
        if self.operation_id.len() != 32
            || self.execution_id.is_empty()
            || self.execution_id.len() > 128
            || self.task_id.is_empty()
            || self.task_id.len() > 128
            || self.worker_id.is_empty()
            || self.worker_id.len() > 128
            || self.authorization_receipt_sha256 == [0; 32]
        {
            return Err(CodecError::Bounds);
        }
        self.write_binding_frame.validate(MAX_INPUT_FRAME_BYTES)?;
        self.request_frame.validate(MAX_INPUT_FRAME_BYTES)?;
        if self.partitions.is_empty() || self.partitions.len() > 256 {
            return Err(CodecError::Bounds);
        }
        let mut last = None;
        for &(stage, partition) in &self.partitions {
            if stage < 0 || partition < 0 || last.is_some_and(|v| v >= (stage, partition)) {
                return Err(CodecError::Inconsistent);
            }
            last = Some((stage, partition));
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalSourceTask {
    pub execution: String,
    pub task_id: String,
    pub stage: i32,
    pub partition: i32,
    pub plan_sha256: Hash,
    pub worker: StageWorker,
    pub admission_seal_sha256: Hash,
    pub attempt_sha256: Hash,
    pub issued_task_sha256: Hash,
    pub physical_inventory_sha256: Hash,
    pub exact_request: ImmutableObjectRef,
    pub deadline_epoch_ms: u64,
    pub terminal: Option<OriginalTaskTerminal>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalTaskTerminal {
    pub report_sequence: u64,
    pub report_sha256: Hash,
    pub winner: ImmutableObjectRef,
    pub rows: u64,
    pub bytes: u64,
    pub objects: u32,
}
impl OriginalSourceTask {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        st(p, &self.execution)?;
        st(p, &self.task_id)?;
        if self.stage < 0 || self.partition < 0 || self.deadline_epoch_ms == 0 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.stage.to_be_bytes());
        p.extend(self.partition.to_be_bytes());
        p.extend(self.deadline_epoch_ms.to_be_bytes());
        for h in [
            &self.plan_sha256,
            &self.admission_seal_sha256,
            &self.attempt_sha256,
            &self.issued_task_sha256,
            &self.physical_inventory_sha256,
        ] {
            nz(h)?;
            p.extend(h);
        }
        self.worker.append(p)?;
        self.exact_request.append(p, MAX_INPUT_FRAME_BYTES)?;
        match &self.terminal {
            None => p.push(0),
            Some(t) => {
                p.push(1);
                t.append(p)?;
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let execution = rs(r)?;
        let task_id = rs(r)?;
        let stage = r.u32()? as i32;
        let partition = r.u32()? as i32;
        let deadline_epoch_ms = r.u64()?;
        let plan_sha256 = h(r)?;
        let admission_seal_sha256 = h(r)?;
        let attempt_sha256 = h(r)?;
        let issued_task_sha256 = h(r)?;
        let physical_inventory_sha256 = h(r)?;
        let worker = StageWorker::read(r)?;
        let exact_request = ImmutableObjectRef::read(r, MAX_INPUT_FRAME_BYTES)?;
        let terminal = match r.u8()? {
            0 => None,
            1 => Some(OriginalTaskTerminal::read(r)?),
            _ => return Err(CodecError::NonCanonical),
        };
        let v = Self {
            execution,
            task_id,
            stage,
            partition,
            plan_sha256,
            worker,
            admission_seal_sha256,
            attempt_sha256,
            issued_task_sha256,
            physical_inventory_sha256,
            exact_request,
            deadline_epoch_ms,
            terminal,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn require_plan(&self, p: &OriginalSourceTaskPlan) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        if self.execution != p.execution
            || self.plan_sha256 != p.commitment()?
            || p.partitions
                .binary_search(&(self.stage, self.partition))
                .is_err()
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn complete(&self, terminal: OriginalTaskTerminal) -> Result<Self, CodecError> {
        if self.terminal.is_some() {
            return Err(CodecError::Inconsistent);
        }
        let next = Self {
            terminal: Some(terminal),
            ..self.clone()
        };
        next.append(&mut Vec::new())?;
        Ok(next)
    }
    pub fn summary(&self) -> Result<ElectedWinnerSummary, CodecError> {
        let t = self.terminal.as_ref().ok_or(CodecError::Inconsistent)?;
        Ok(ElectedWinnerSummary {
            stage: self.stage,
            partition: self.partition,
            attempt_sha256: self.attempt_sha256,
            issued_sha256: self.issued_task_sha256,
            fragment_sha256: t.winner.content_sha256,
            rows: t.rows,
            bytes: t.bytes,
            objects: t.objects,
        })
    }
}
impl OriginalTaskTerminal {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.report_sequence == 0
            || self.rows == 0
            || self.rows > 4096
            || self.bytes == 0
            || self.bytes > 256 * 1024 * 1024
            || self.objects == 0
            || self.objects > 256
        {
            return Err(CodecError::Bounds);
        }
        nz(&self.report_sha256)?;
        p.extend(self.report_sequence.to_be_bytes());
        p.extend(self.report_sha256);
        self.winner.append(p, MAX_WINNER_FRAME_BYTES)?;
        p.extend(self.rows.to_be_bytes());
        p.extend(self.bytes.to_be_bytes());
        p.extend(self.objects.to_be_bytes());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            report_sequence: r.u64()?,
            report_sha256: h(r)?,
            winner: ImmutableObjectRef::read(r, MAX_WINNER_FRAME_BYTES)?,
            rows: r.u64()?,
            bytes: r.u64()?,
            objects: r.u32()?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
pub fn elect_original_cohort(
    plan: &OriginalSourceTaskPlan,
    tasks: &[OriginalSourceTask],
) -> Result<OriginalElectedCohort, CodecError> {
    if tasks.len() != plan.partitions.len() {
        return Err(CodecError::Inconsistent);
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut winners = Vec::with_capacity(tasks.len());
    for (task, partition) in tasks.iter().zip(&plan.partitions) {
        task.require_plan(plan)?;
        if (task.stage, task.partition) != *partition || !seen.insert(task.task_id.as_str()) {
            return Err(CodecError::Inconsistent);
        }
        winners.push(task.summary()?);
    }
    let v = OriginalElectedCohort {
        logical_allocation_sha256: plan.logical_allocation_sha256,
        winners,
    };
    v.commitment()?;
    Ok(v)
}
/// Exact current original security/owner facts. No stale session or mere
/// Coordinator role can grant the source write.
pub struct CurrentSourceTask<'a> {
    pub head: &'a SourceHead,
    pub route: &'a crate::command::MetaScopeRoute,
    pub execution_route: &'a crate::command::MetaScopeRoute,
    pub acl: crate::source::acl::CurrentAcl<'a>,
    pub catalog: &'a crate::source::catalog::CatalogDescriptor,
    pub anchor: &'a crate::state::AnchorState,
    pub admission: &'a crate::source::query::OriginalQueryAdmission,
    pub current_at: InstantValue,
    pub coordinator_certificate_sha256: Hash,
    pub coordinator_enrollment_revision: u64,
}
impl CurrentSourceTask<'_> {
    pub fn require(&self, p: &OriginalSourceTaskPlan) -> Result<(), CodecError> {
        p.commitment()?;
        self.require_owner(&p.authority)
    }
    pub fn require_owner(&self, p: &OriginalTaskOwner) -> Result<(), CodecError> {
        p.commitment()?;
        p.require_head(self.head)?;
        let lance = p.source.lance()?;
        self.route.validate()?;
        self.execution_route.validate()?;
        self.current_at.validate()?;
        self.acl.require_insert(&p.principal, &lance.table)?;
        self.catalog.require_lance_source(
            &lance.table,
            &lance.deployment_incarnation,
            lance.deployment_revision,
            &lance.dataset_uri,
        )?;
        let a = &self.anchor.anchor;
        let q = self.admission;
        if self.route.scope_id != crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE
            || self.execution_route.scope_id != p.execution_scope
            || self.route.group_id != self.execution_route.group_id
            || self.route.cluster_incarnation != self.execution_route.cluster_incarnation
            || self.coordinator_certificate_sha256 != p.coordinator_certificate_sha256
            || self.coordinator_enrollment_revision != p.coordinator_enrollment_revision
            || a.execution_id != p.execution
            || a.owner_id != p.owner
            || a.owner_incarnation != p.owner_incarnation
            || a.fencing_token != p.fence
            || self.current_at < a.acquired_at
            || self.current_at >= a.expires_at
            || q.owner.tenant != lance.table.tenant
            || q.owner.principal != p.principal
            || q.query_operation_id != p.execution.as_bytes()
            || q.commitment()? != p.query_admission_sha256
            || self.current_at < q.admitted_at
            || self.current_at >= q.expires_at
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn require_worker(
        &self,
        p: &OriginalSourceTaskPlan,
        w: &StageWorker,
        selected: &CurrentStageWorker<'_>,
        issuing: bool,
    ) -> Result<(), CodecError> {
        self.require(p)?;
        selected.require_stable(
            w,
            p.source.lance()?.stable_scope(&p.base_schema_sha256)?,
            issuing,
        )
    }
}

/// The same canonical v2 bytes are hashed at issue, selection and completion.
pub fn canonical_attempt(
    attempt: &meta_capability::original_v2::pangrova::protocol::v2::TaskAttemptId,
) -> Vec<u8> {
    prost::Message::encode_to_vec(attempt)
}

/// Exact canonical attempt shared by authenticated task selections.
pub fn decode_canonical_attempt(
    raw: &[u8],
    expected_sha256: &Hash,
) -> Result<meta_capability::original_v2::pangrova::protocol::v2::TaskAttemptId, CodecError> {
    use meta_capability::original_v2::pangrova::protocol::v2::TaskAttemptId;
    use prost::Message;
    if raw.is_empty() || raw.len() > 2048 || sha(raw) != *expected_sha256 {
        return Err(CodecError::Inconsistent);
    }
    let v = TaskAttemptId::decode(raw).map_err(|_| CodecError::NonCanonical)?;
    if canonical_attempt(&v) != raw {
        return Err(CodecError::NonCanonical);
    }
    Ok(v)
}

/// Compare the exact original admitted attempt bytes with current selected Worker and owner.
pub fn require_selected_worker_attempt(
    raw: &[u8],
    task: &OriginalSourceTask,
    plan: &OriginalSourceTaskPlan,
    epoch: u64,
) -> Result<(), CodecError> {
    let v = decode_canonical_attempt(raw, &task.attempt_sha256)?;
    let p = &plan.authority;
    let owner = v.execution_owner.as_ref().ok_or(CodecError::Inconsistent)?;
    let worker = v
        .worker_execution_identity
        .as_ref()
        .ok_or(CodecError::Inconsistent)?;
    if v.query_or_job_id != task.execution
        || v.task_id != task.task_id
        || v.stage_id != task.stage
        || v.partition_id != task.partition
        || v.control_epoch != epoch
        || v.plan_epoch == 0
        || v.fencing_token == 0
        || owner.owner_id != p.owner
        || owner.owner_incarnation != p.owner_incarnation
        || owner.fencing_token != p.fence as u64
        || worker.admission_domain_id != task.worker.fence.identity.admission_domain_id
        || worker.incarnation_id != task.worker.fence.identity.incarnation_id
    {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}

/// Real original TaskRequest and canonical TaskAdmissionSealRequest
/// verification, outside replicated apply. Its input bytes come only from
/// positively verified exact immutable source frames. Original Java network
/// admission and exact provider qualification remain mandatory.
pub fn verify_original_task_issue(
    plan: &OriginalSourceTaskPlan,
    current: &CurrentSourceTask<'_>,
    selected: &CurrentStageWorker<'_>,
    worker: StageWorker,
    exact_request: ImmutableObjectRef,
    frames: &frames::CanonicalTaskFrames<'_>,
) -> Result<OriginalSourceTask, CodecError> {
    use meta_capability::original_v2::pangrova::protocol::v2::{
        write_output_binding::Binding, Checksum,
    };
    use prost::Message;
    current.require_worker(plan, &worker, selected, true)?;
    let lance = plan.source.lance()?;
    frames.require_exact_inputs(&exact_request, &plan.original_write_binding)?;
    let (request, seal, binding) = frames.messages();
    let canonical_descriptor =
        meta_capability::runtime_descriptor_sha256().map_err(|_| CodecError::Inconsistent)?;
    let protocol = request.protocol.as_ref().ok_or(CodecError::Inconsistent)?;
    let attempt = request.attempt.as_ref().ok_or(CodecError::Inconsistent)?;
    let owner = attempt
        .execution_owner
        .as_ref()
        .ok_or(CodecError::Inconsistent)?;
    let worker_identity = attempt
        .worker_execution_identity
        .as_ref()
        .ok_or(CodecError::Inconsistent)?;
    let sec = request.security.as_ref().ok_or(CodecError::Inconsistent)?;
    let matches = |c: Option<&Checksum>, h: &Hash| {
        c.is_some_and(|c| c.algorithm == 1 && c.digest == h.as_slice())
    };
    let now_ms = i128::from(current.current_at.epoch_second) * 1000
        + i128::from(current.current_at.nano / 1_000_000);
    if protocol.major != 2
        || protocol.minor != 0
        || protocol.rollout_epoch != "ai-native-function-resource-r3"
        || protocol.descriptor_set_sha256 != canonical_descriptor
        || seal.protocol.as_ref() != Some(protocol)
        || seal.attempt.as_ref() != Some(attempt)
        || !matches(
            seal.canonical_request_checksum.as_ref(),
            &exact_request.content_sha256,
        )
        || seal.deadline_epoch_ms != request.deadline_epoch_ms
        || i128::from(request.deadline_epoch_ms) <= now_ms
        || attempt.query_or_job_id != plan.execution
        || attempt.task_id.is_empty()
        || attempt.plan_epoch == 0
        || attempt.control_epoch != current.execution_route.authority_epoch
        || attempt.fencing_token == 0
        || owner.owner_id != plan.owner
        || owner.owner_incarnation != plan.owner_incarnation
        || owner.fencing_token != plan.fence as u64
        || worker_identity.admission_domain_id != worker.fence.identity.admission_domain_id
        || worker_identity.incarnation_id != worker.fence.identity.incarnation_id
        || sec.tenant_id != lance.table.tenant
        || sec.principal != plan.principal
        || request.task_kind != 2
        || !request.worker_local_storage_bindings.is_empty()
        || request.worker_local_copy_input.is_some()
        || request.worker_local_retained_file.is_some()
        || request.worker_local_generated_input_witness_read.is_some()
        || request.cdc_ingest.is_some()
        || request.compaction_stage.is_some()
    {
        return Err(CodecError::Inconsistent);
    }
    let Some(Binding::Lance(original)) = binding.binding.as_ref() else {
        return Err(CodecError::Inconsistent);
    };
    let write = request
        .execution_options
        .as_ref()
        .and_then(|e| e.write.as_ref())
        .ok_or(CodecError::Inconsistent)?;
    let Some(Binding::Lance(bound)) = write
        .output_binding
        .as_ref()
        .and_then(|b| b.binding.as_ref())
    else {
        return Err(CodecError::Inconsistent);
    };
    let allocation = original
        .original_input_allocation
        .as_ref()
        .ok_or(CodecError::Inconsistent)?;
    let issued = bound
        .original_input_task
        .as_ref()
        .ok_or(CodecError::Inconsistent)?;
    let authority = issued
        .storage_authority
        .as_ref()
        .ok_or(CodecError::Inconsistent)?;
    let output = original
        .output_handle
        .as_ref()
        .ok_or(CodecError::Inconsistent)?;
    let catalog = original.catalog.as_ref().ok_or(CodecError::Inconsistent)?;
    match (
        &plan.source,
        &original.base_snapshot,
        &current.head.accepted,
    ) {
        (OriginalTaskSource::LanceGenesis(_), None, None)
            if original.operation == 1
                && plan.base_version == 0
                && plan.base_head_revision == 1
                && current.head.rows == 0
                && current.head.ordinary.is_none() => {}
        (OriginalTaskSource::Lance(_) | OriginalTaskSource::LanceRetainedMedia(_) | OriginalTaskSource::LanceRetainedFile { .. }, Some(base), Some(accepted))
            if original.operation == 2
                && base.closure_profile == 2
                && base.dataset_uri == lance.dataset_uri
                && base.version == plan.base_version
                && base.table_id == lance.table_id
                && base.tenant_id == lance.table.tenant
                && base.table_generation == lance.generation
                && base.catalog.as_ref() == Some(catalog)
                && base.membership_id
                    == crate::source::publication::hex(&accepted.membership_id)
                && base.manifest_relative_path == accepted.manifest_relative_path
                && base.size_bytes == accepted.manifest.size_bytes as u64
                && matches(
                    base.manifest_sha256.as_ref(),
                    &accepted.manifest.content_sha256,
                )
                && base.naming_scheme == "V2"
                && base.accepted_origin_catalog_revision == lance.deployment_revision
                && base.exact_revision_scope_sha256 == lance.exact_storage_scope_sha256
                && matches(
                    base.physical_schema_sha256.as_ref(),
                    &plan.base_schema_sha256,
                ) => {}
        _ => return Err(CodecError::Inconsistent),
    }
    let attempt_sha = sha(&canonical_attempt(attempt));
    let issued_sha = sha(&issued.encode_to_vec());
    let prefix = format!(
        "{}/attempt-{}",
        original.allocation_staging_prefix,
        crate::source::publication::hex(&attempt_sha)
    );
    let root = format!("{}/{}/original-arrow", original.dataset_uri, prefix);
    let expected_table = format!(
        "{}.{}.{}",
        lance.table.catalog, lance.table.schema, lance.table.table
    );
    let grant = request
        .resource_grant
        .as_ref()
        .ok_or(CodecError::Inconsistent)?;
    if let Some(file) = &allocation.retained_file {
        let bytes = file.revision.as_ref().and_then(|r| r.size_bytes).ok_or(CodecError::Inconsistent)?;
        let spill = allocation.maximum_total_bytes.checked_add(bytes).ok_or(CodecError::Bounds)?;
        if attempt.stage_id != 0 || attempt.partition_id != 0 || !request.splits.is_empty()
            || !request.exchange_inputs.is_empty() || !request.operator_bindings.is_empty()
            || grant.object_store_read_bytes < bytes || grant.spill_bytes < spill {
            return Err(CodecError::Inconsistent);
        }
    }
    let oss = lance.dataset_uri.starts_with("oss://");
    if original.original_input_task.is_some()
        || original.ordinary_file.is_some()
        || !original.ordinary_file_vectors.is_empty()
        || original.expected_read_version != plan.base_version
        || original.dataset_uri != lance.dataset_uri
        || original.write_id.is_empty()
        || original.generation.is_empty()
        || original.allocation_staging_prefix.is_empty()
        || !matches(
            original.schema_fence_sha256.as_ref(),
            &plan.base_schema_sha256,
        )
        || catalog.catalog_name != lance.table.catalog
        || catalog.catalog_incarnation_id != lance.deployment_incarnation
        || catalog.catalog_revision != lance.deployment_revision
        || catalog.connector_provider != "lance"
        || !matches(
            catalog.configuration_fingerprint.as_ref(),
            &current.catalog.configuration_fingerprint_sha256,
        )
        || output.payload.is_empty()
        || !matches(output.payload_checksum.as_ref(), &sha(&output.payload))
        || output.write_column_names != original.write_column_names
        || allocation.write_id != original.write_id
        || allocation.generation != original.generation
        || !matches(
            allocation.dataset_schema_fence_sha256.as_ref(),
            &plan.base_schema_sha256,
        )
        || allocation.write_column_names.is_empty()
        || allocation.write_column_names != original.write_column_names
        || allocation.logical_schema_ipc.is_empty()
        || !matches(
            allocation.logical_schema_sha256.as_ref(),
            &sha(&allocation.logical_schema_ipc),
        )
        || sha(&allocation.encode_to_vec()) != plan.logical_allocation_sha256
        || !retained::matches_original(&plan.source, current.head, original, &plan.execution)
        || !(1..=4096).contains(&allocation.maximum_rows)
        || !(1..=256).contains(&allocation.maximum_objects)
        || !(1..=64 * 1024 * 1024 - 64 * 1024).contains(&allocation.maximum_object_bytes)
        || allocation.maximum_total_bytes < allocation.maximum_object_bytes
        || allocation.maximum_total_bytes > 256 * 1024 * 1024
        || grant.spill_bytes < allocation.maximum_total_bytes
        || grant.object_store_write_bytes < allocation.maximum_total_bytes
        || issued.task_attempt.as_ref() != Some(attempt)
        || !matches(
            issued.logical_allocation_sha256.as_ref(),
            &plan.logical_allocation_sha256,
        )
        || authority.catalog.as_ref() != Some(catalog)
        || authority.root_uri != root
        || authority.require_s3_version == oss
        || authority.exact_revision_provider != if oss { 2 } else { 0 }
        || authority.exact_revision_scope_sha256.len() != 32
        || authority
            .exact_revision_scope_sha256
            .iter()
            .all(|v| *v == 0)
        || issued.object_uris.len() != allocation.maximum_objects as usize
        || !issued
            .object_uris
            .iter()
            .enumerate()
            .all(|(n, u)| *u == format!("{root}/segment-{n}.arrow"))
        || write.target_table != expected_table
        || write.write_mode != "INSERT"
    {
        return Err(CodecError::Inconsistent);
    }
    let mut expected = original.clone();
    expected.transaction_staging_prefix = prefix;
    expected.original_input_task = Some(issued.clone());
    if &expected != bound {
        return Err(CodecError::Inconsistent);
    }
    let mut inventory = b"PANGROVA-META-ORIGINAL-PHYSICAL-WRITE-ISSUANCE-V17\0".to_vec();
    for s in [
        &lance.table.tenant,
        &catalog.connector_provider,
        &catalog.catalog_name,
        &catalog.catalog_incarnation_id,
        &expected_table,
        &original.write_id,
        &original.generation,
        &issued.object_uris[0],
    ] {
        st(&mut inventory, s)?;
    }
    inventory.extend(catalog.catalog_revision.to_be_bytes());
    inventory.extend(original.expected_read_version.to_be_bytes());
    inventory.extend(sha(&output.payload));
    inventory.extend(issued_sha);
    inventory.extend((issued.object_uris.len() as u32).to_be_bytes());
    for u in &issued.object_uris {
        st(&mut inventory, u)?;
    }
    let v = OriginalSourceTask {
        execution: plan.execution.clone(),
        task_id: attempt.task_id.clone(),
        stage: attempt.stage_id,
        partition: attempt.partition_id,
        plan_sha256: plan.commitment()?,
        worker,
        admission_seal_sha256: frames.seal_sha256(),
        attempt_sha256: attempt_sha,
        issued_task_sha256: issued_sha,
        physical_inventory_sha256: sha(&inventory),
        exact_request,
        deadline_epoch_ms: request.deadline_epoch_ms,
        terminal: None,
    };
    v.require_plan(plan)?;
    Ok(v)
}

/// Positive original Worker terminal report and separately verified exact
/// immutable elected winner frame. The selected original task request is
/// reopened, not reconstructed from a later Worker, and the sole original
/// fragment verifier is used by both this path and the stage input frame.
pub fn verify_original_task_terminal(
    plan: &OriginalSourceTaskPlan,
    current: &CurrentSourceTask<'_>,
    selected: &CurrentStageWorker<'_>,
    task: &OriginalSourceTask,
    report_sequence: u64,
    raw_report: &[u8],
    winner: ImmutableObjectRef,
    raw_winner: &[u8],
    raw_original_task: &[u8],
) -> Result<OriginalTaskTerminal, CodecError> {
    use meta_capability::original_v2::pangrova::protocol::v2::{
        write_output_binding::Binding, LanceOriginalArrowInputFragment, TaskReport, TaskRequest,
    };
    use prost::Message;
    current.require_worker(plan, &task.worker, selected, false)?;
    task.require_plan(plan)?;
    if task.terminal.is_some()
        || report_sequence == 0
        || raw_report.is_empty()
        || raw_report.len() > 64 * 1024
        || raw_winner.is_empty()
        || raw_winner.len() as u64 > MAX_WINNER_FRAME_BYTES
        || raw_original_task.len() as u64 > MAX_INPUT_FRAME_BYTES
    {
        return Err(CodecError::Bounds);
    }
    winner.validate(MAX_WINNER_FRAME_BYTES)?;
    if winner.size_bytes != raw_winner.len() as i64
        || winner.content_sha256 != sha(raw_winner)
        || task.exact_request.size_bytes != raw_original_task.len() as i64
        || task.exact_request.content_sha256 != sha(raw_original_task)
    {
        return Err(CodecError::Inconsistent);
    }
    let request = TaskRequest::decode(raw_original_task).map_err(|_| CodecError::NonCanonical)?;
    let report = TaskReport::decode(raw_report).map_err(|_| CodecError::NonCanonical)?;
    let fragment = LanceOriginalArrowInputFragment::decode(raw_winner)
        .map_err(|_| CodecError::NonCanonical)?;
    if request.encode_to_vec() != raw_original_task
        || report.encode_to_vec() != raw_report
        || fragment.encode_to_vec() != raw_winner
    {
        return Err(CodecError::NonCanonical);
    }
    let attempt = request.attempt.as_ref().ok_or(CodecError::Inconsistent)?;
    // Original FINISHED report, exact same issued Worker/attempt; no inference
    // from failed/cancelled/retired incarnation alone or ordinary telemetry.
    if report.attempt.as_ref() != Some(attempt)
        || report.state != 4
        || report.error.is_some()
        || report.report_origin != 1
        || report.execution_drain_state != 1
        || report
            .coverage
            .as_ref()
            .is_none_or(|c| c.completion_state != 1)
        || report.native_task_stats.is_none()
        || report
            .output_manifest_checksum
            .as_ref()
            .is_none_or(|c| c.algorithm != 1 || c.digest != winner.content_sha256)
        || sha(&canonical_attempt(attempt)) != task.attempt_sha256
    {
        return Err(CodecError::Inconsistent);
    }
    let Some(Binding::Lance(bound)) = request
        .execution_options
        .as_ref()
        .and_then(|e| e.write.as_ref())
        .and_then(|w| w.output_binding.as_ref())
        .and_then(|b| b.binding.as_ref())
    else {
        return Err(CodecError::Inconsistent);
    };
    let alloc = bound
        .original_input_allocation
        .as_ref()
        .ok_or(CodecError::Inconsistent)?;
    let issued = bound
        .original_input_task
        .as_ref()
        .ok_or(CodecError::Inconsistent)?;
    if fragment.issued_task.as_ref() != Some(issued)
        || sha(&issued.encode_to_vec()) != task.issued_task_sha256
        || sha(&alloc.encode_to_vec()) != plan.logical_allocation_sha256
    {
        return Err(CodecError::Inconsistent);
    }
    let summary = crate::source::input::verify_original_winner(
        &plan.execution,
        alloc,
        &fragment,
        &mut std::collections::BTreeSet::new(),
        &mut std::collections::BTreeSet::new(),
    )?;
    if summary.attempt_sha256 != task.attempt_sha256
        || summary.issued_sha256 != task.issued_task_sha256
        || summary.fragment_sha256 != winner.content_sha256
        || summary.stage != task.stage
        || summary.partition != task.partition
    {
        return Err(CodecError::Inconsistent);
    }
    let v = OriginalTaskTerminal {
        report_sequence,
        report_sha256: sha(raw_report),
        winner,
        rows: summary.rows,
        bytes: summary.bytes,
        objects: summary.objects,
    };
    v.append(&mut Vec::new())?;
    Ok(v)
}

/// One original elected attempt selected per planned partition, atomically
/// with the task issuance. This is an index to that same task, not a
/// second owner. Positive terminal proof is required before election.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalTaskPartition {
    pub execution: String,
    pub stage: i32,
    pub partition: i32,
    pub task_id: String,
    pub plan_sha256: Hash,
    pub issued: bool,
}
impl OriginalTaskPartition {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        st(p, &self.execution)?;
        st(p, &self.task_id)?;
        if self.stage < 0 || self.partition < 0 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.stage.to_be_bytes());
        p.extend(self.partition.to_be_bytes());
        nz(&self.plan_sha256)?;
        p.extend(self.plan_sha256);
        p.push(u8::from(self.issued));
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let execution = rs(r)?;
        let task_id = rs(r)?;
        let v = Self {
            execution,
            task_id,
            stage: r.u32()? as i32,
            partition: r.u32()? as i32,
            plan_sha256: h(r)?,
            issued: match r.u8()? {
                0 => false,
                1 => true,
                _ => return Err(CodecError::NonCanonical),
            },
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn require_task(&self, task: &OriginalSourceTask) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        if !self.issued
            || self.execution != task.execution
            || self.task_id != task.task_id
            || self.stage != task.stage
            || self.partition != task.partition
            || self.plan_sha256 != task.plan_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SourceTaskAction {
    FreezePlan,
    Issue {
        task: Box<OriginalSourceTask>,
    },
    Finish {
        task_id: String,
        terminal: OriginalTaskTerminal,
    },
    /// Derived by the original Worker-only canonical report verifier. Unlike tag 3,
    /// also records its provider-verified winner revision in the same transaction.
    FinishOriginal {
        task_id: String,
        terminal: OriginalTaskTerminal,
        original_operation: Hash,
    },
    Elect {
        fingerprint: Hash,
    },
    Register {
        task: Box<OriginalSourceTask>,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceTaskIntent {
    pub plan: OriginalSourceTaskPlan,
    pub accepted_actor_certificate_sha256: Hash,
    pub action: SourceTaskAction,
}
impl SourceTaskIntent {
    pub fn tag(&self) -> u8 {
        match self.action {
            SourceTaskAction::FreezePlan => 1,
            SourceTaskAction::Issue { .. } => 2,
            SourceTaskAction::Finish { .. } => 3,
            SourceTaskAction::FinishOriginal { .. } => 9,
            SourceTaskAction::Elect { .. } => 4,
            SourceTaskAction::Register { .. } => 5,
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.plan.append(p)?;
        nz(&self.accepted_actor_certificate_sha256)?;
        p.extend(self.accepted_actor_certificate_sha256);
        p.push(self.tag());
        match &self.action {
            SourceTaskAction::FreezePlan => Ok(()),
            SourceTaskAction::Issue { task } => {
                if task.terminal.is_some() {
                    return Err(CodecError::Inconsistent);
                }
                task.append(p)
            }
            SourceTaskAction::Finish { task_id, terminal } => {
                st(p, task_id)?;
                terminal.append(p)
            }
            SourceTaskAction::FinishOriginal {
                task_id,
                terminal,
                original_operation,
            } => {
                st(p, task_id)?;
                terminal.append(p)?;
                nz(original_operation)?;
                p.extend(original_operation);
                Ok(())
            }
            SourceTaskAction::Elect { fingerprint } => {
                nz(fingerprint)?;
                p.extend(fingerprint);
                Ok(())
            }
            SourceTaskAction::Register { task } => {
                if task.terminal.is_some() {
                    return Err(CodecError::Inconsistent);
                }
                task.as_ref().append(p)
            }
        }
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let plan = OriginalSourceTaskPlan::read(r)?;
        let accepted_actor_certificate_sha256 = h(r)?;
        let action = match r.u8()? {
            1 => SourceTaskAction::FreezePlan,
            2 => SourceTaskAction::Issue {
                task: Box::new(OriginalSourceTask::read(r)?),
            },
            3 => SourceTaskAction::Finish {
                task_id: rs(r)?,
                terminal: OriginalTaskTerminal::read(r)?,
            },
            4 => SourceTaskAction::Elect { fingerprint: h(r)? },
            9 => SourceTaskAction::FinishOriginal {
                task_id: rs(r)?,
                terminal: OriginalTaskTerminal::read(r)?,
                original_operation: h(r)?,
            },
            5 => SourceTaskAction::Register {
                task: Box::new(OriginalSourceTask::read(r)?),
            },
            _ => return Err(CodecError::Kind),
        };
        let v = Self {
            plan,
            accepted_actor_certificate_sha256,
            action,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
pub struct CurrentTaskCommand<'a> {
    pub current: &'a CurrentSourceTask<'a>,
    pub selected_plan: Option<&'a OriginalSourceTaskPlan>,
    pub worker: Option<CurrentStageWorker<'a>>,
    pub task: Option<&'a OriginalSourceTask>,
    pub partition: Option<&'a OriginalTaskPartition>,
    pub selected_frame: Option<&'a OriginalTaskFrame>,
    pub complete_roster: &'a [OriginalSourceTask],
    pub journal: Option<&'a crate::source::publication::OriginalWriteJournal>,
}
pub struct TaskCommandPlan {
    pub cells: Vec<crate::source::publication::SourceCell>,
    pub entered_now: bool,
}
/// Exact original task-registration state at one selected source read cut.
pub struct CurrentTaskRegistration<'a> {
    pub current: &'a CurrentSourceTask<'a>,
    pub worker: CurrentStageWorker<'a>,
    pub signed_source: &'a SignedSourceQualification,
    pub selected_plan: Option<&'a OriginalSourceTaskPlan>,
    pub selected_task: Option<&'a OriginalSourceTask>,
    pub selected_partition: Option<&'a OriginalTaskPartition>,
    pub logical_frame: Option<&'a OriginalTaskFrame>,
    pub request_frame: Option<&'a OriginalTaskFrame>,
    pub journal: Option<&'a crate::source::publication::OriginalWriteJournal>,
}
fn task_frame_target(revision: &ImmutableObjectRef) -> Result<ImmutableObjectTarget, CodecError> {
    revision.validate(MAX_INPUT_FRAME_BYTES)?;
    Ok(ImmutableObjectTarget {
        provider: revision.provider,
        scope_sha256: revision.scope_sha256,
        object_key: revision.object_key.clone(),
        size_bytes: revision.size_bytes,
        content_sha256: revision.content_sha256,
    })
}
fn verified_task_frame(
    owner: &OriginalTaskOwner,
    role: &TaskFrameRole,
    qualification: &SignedSourceQualification,
    operation: &[u8],
    revision: &ImmutableObjectRef,
) -> Result<OriginalTaskFrame, CodecError> {
    let target = task_frame_target(revision)?;
    qualification
        .frame_provider
        .require_task_target(owner, role, &target)?;
    opaque(operation)?;
    let mut digest = Sha256::new();
    digest.update(b"PANGROVA-META-ORIGINAL-TASK-FRAME-START-V17\0");
    digest.update(owner.commitment()?);
    let mut encoded_role = Vec::new();
    role.append(&mut encoded_role)?;
    digest.update(encoded_role);
    digest.update(operation);
    Ok(OriginalTaskFrame {
        owner: owner.clone(),
        role: role.clone(),
        target,
        provider_authority_sha256: qualification.frame_authority_sha256,
        phase: FrameTransferPhase::Verified {
            start_sha256: digest.finalize().into(),
            revision: revision.clone(),
        },
    })
}
impl SourceTaskIntent {
    pub fn require_registration_authority(
        &self,
        c: &CurrentTaskRegistration<'_>,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        c.current.require(&self.plan)?;
        let SourceTaskAction::Register { task } = &self.action else {
            return Err(CodecError::Kind);
        };
        if self.accepted_actor_certificate_sha256 != self.plan.coordinator_certificate_sha256
            || task.terminal.is_some()
        {
            return Err(CodecError::Inconsistent);
        }
        task.require_plan(&self.plan)?;
        let owner = &self.plan.authority;
        let lance = owner.source.lance()?;
        let stable = lance.stable_scope(&owner.base_schema_sha256)?;
        if c.signed_source.stable_scope_sha256 != stable {
            return Err(CodecError::Inconsistent);
        }
        c.current
            .require_worker(&self.plan, &task.worker, &c.worker, true)?;
        let n = i128::from(c.current.current_at.epoch_second) * 1000
            + i128::from(c.current.current_at.nano / 1_000_000);
        if i128::from(task.deadline_epoch_ms) <= n {
            return Err(CodecError::Inconsistent);
        }
        let logical_role = TaskFrameRole::Logical;
        let request_role = TaskFrameRole::Request {
            stage: task.stage,
            partition: task.partition,
            task: task.task_id.clone(),
        };
        c.signed_source.frame_provider.require_task_target(
            owner,
            &logical_role,
            &task_frame_target(&self.plan.original_write_binding)?,
        )?;
        c.signed_source.frame_provider.require_task_target(
            owner,
            &request_role,
            &task_frame_target(&task.exact_request)?,
        )?;
        Ok(())
    }
    pub fn require_registration_current(
        &self,
        c: &CurrentTaskRegistration<'_>,
    ) -> Result<(), CodecError> {
        if c.journal.is_some() {
            return Err(CodecError::Inconsistent);
        }
        self.require_registration_authority(c)?;
        let SourceTaskAction::Register { task } = &self.action else {
            return Err(CodecError::Kind);
        };
        let owner = &self.plan.authority;
        let logical_role = TaskFrameRole::Logical;
        let request_role = TaskFrameRole::Request {
            stage: task.stage,
            partition: task.partition,
            task: task.task_id.clone(),
        };
        match (
            c.selected_plan,
            c.selected_task,
            c.selected_partition,
            c.logical_frame,
            c.request_frame,
        ) {
            (None, None, None, None, None) => Ok(()),
            (Some(plan), None, None, Some(frame), None) if plan == &self.plan => {
                frame.require_verified(owner, &logical_role, &self.plan.original_write_binding)?;
                if frame.provider_authority_sha256 != c.signed_source.frame_authority_sha256 {
                    return Err(CodecError::Inconsistent);
                }
                Ok(())
            }
            (Some(plan), Some(indexed), Some(index), Some(frame), Some(request_frame))
                if plan == &self.plan && indexed == task.as_ref() =>
            {
                frame.require_verified(owner, &logical_role, &self.plan.original_write_binding)?;
                if frame.provider_authority_sha256 != c.signed_source.frame_authority_sha256 {
                    return Err(CodecError::Inconsistent);
                }
                request_frame.require_verified(owner, &request_role, &task.exact_request)?;
                if request_frame.provider_authority_sha256 != c.signed_source.frame_authority_sha256
                {
                    return Err(CodecError::Inconsistent);
                }
                index.require_task(task)
            }
            _ => Err(CodecError::Inconsistent),
        }
    }
    pub fn plan_registration(
        &self,
        c: &CurrentTaskRegistration<'_>,
        operation: &[u8],
        applied_revision: u64,
    ) -> Result<TaskCommandPlan, CodecError> {
        use crate::source::publication::SourceCell;
        self.require_registration_current(c)?;
        let SourceTaskAction::Register { task } = &self.action else {
            return Err(CodecError::Kind);
        };
        let owner = &self.plan.authority;
        let mut cells = Vec::new();
        let logical_role = TaskFrameRole::Logical;
        if c.selected_plan.is_none() {
            cells.push(SourceCell::TaskPlan(self.plan.clone()));
            cells.push(SourceCell::TaskFrame(verified_task_frame(
                owner,
                &logical_role,
                c.signed_source,
                operation,
                &self.plan.original_write_binding,
            )?));
        }
        if c.selected_task.is_none() {
            let request_role = TaskFrameRole::Request {
                stage: task.stage,
                partition: task.partition,
                task: task.task_id.clone(),
            };
            cells.push(SourceCell::TaskFrame(verified_task_frame(
                owner,
                &request_role,
                c.signed_source,
                operation,
                &task.exact_request,
            )?));
            cells.push(SourceCell::TaskPartition(OriginalTaskPartition {
                execution: task.execution.clone(),
                stage: task.stage,
                partition: task.partition,
                task_id: task.task_id.clone(),
                plan_sha256: self.plan.commitment()?,
                issued: true,
            }));
            cells.push(SourceCell::Task(task.as_ref().clone()));
        }
        for cell in &cells {
            cell.encode(applied_revision)?;
        }
        Ok(TaskCommandPlan {
            cells,
            entered_now: false,
        })
    }
    pub fn require_current(&self, c: &CurrentTaskCommand<'_>) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        c.current.require(&self.plan)?;
        if !matches!(
            self.action,
            SourceTaskAction::FreezePlan | SourceTaskAction::Register { .. }
        ) && c.selected_plan != Some(&self.plan)
        {
            return Err(CodecError::Inconsistent);
        }
        if matches!(self.action, SourceTaskAction::Register { .. })
            && c.selected_plan.is_some_and(|plan| plan != &self.plan)
        {
            return Err(CodecError::Inconsistent);
        }
        let actor = match &self.action {
            SourceTaskAction::Issue { task } => {
                c.current.require_worker(
                    &self.plan,
                    &task.worker,
                    c.worker.as_ref().ok_or(CodecError::Inconsistent)?,
                    true,
                )?;
                let n = i128::from(c.current.current_at.epoch_second) * 1000
                    + i128::from(c.current.current_at.nano / 1_000_000);
                if i128::from(task.deadline_epoch_ms) <= n {
                    return Err(CodecError::Inconsistent);
                }
                self.plan.coordinator_certificate_sha256
            }
            SourceTaskAction::Register { task } => {
                c.current.require_worker(
                    &self.plan,
                    &task.worker,
                    c.worker.as_ref().ok_or(CodecError::Inconsistent)?,
                    true,
                )?;
                let n = i128::from(c.current.current_at.epoch_second) * 1000
                    + i128::from(c.current.current_at.nano / 1_000_000);
                if i128::from(task.deadline_epoch_ms) <= n {
                    return Err(CodecError::Inconsistent);
                }
                self.plan.coordinator_certificate_sha256
            }
            SourceTaskAction::Finish { task_id, .. }
            | SourceTaskAction::FinishOriginal { task_id, .. } => {
                let t = c.task.ok_or(CodecError::Inconsistent)?;
                if &t.task_id != task_id {
                    return Err(CodecError::Inconsistent);
                }
                c.current.require_worker(
                    &self.plan,
                    &t.worker,
                    c.worker.as_ref().ok_or(CodecError::Inconsistent)?,
                    false,
                )?;
                t.worker.certificate_sha256
            }
            _ => self.plan.coordinator_certificate_sha256,
        };
        if actor != self.accepted_actor_certificate_sha256 {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn plan_new(&self, c: &CurrentTaskCommand<'_>) -> Result<TaskCommandPlan, CodecError> {
        use crate::source::publication::{OriginalWriteJournal, SourceCell, WriteState};
        self.require_current(c)?;
        if c.journal.is_some() {
            return Err(CodecError::Inconsistent);
        }
        let cells = match &self.action {
            SourceTaskAction::FreezePlan if c.selected_plan.is_none() => {
                c.selected_frame
                    .ok_or(CodecError::Inconsistent)?
                    .require_verified(
                        &self.plan.authority,
                        &TaskFrameRole::Logical,
                        &self.plan.original_write_binding,
                    )?;
                vec![SourceCell::TaskPlan(self.plan.clone())]
            }
            SourceTaskAction::Issue { task } if c.task.is_none() => {
                task.require_plan(&self.plan)?;
                let old = c.partition.ok_or(CodecError::Inconsistent)?;
                if old.issued
                    || old.execution != task.execution
                    || old.stage != task.stage
                    || old.partition != task.partition
                    || old.task_id != task.task_id
                    || old.plan_sha256 != task.plan_sha256
                {
                    return Err(CodecError::Inconsistent);
                }
                c.selected_frame
                    .ok_or(CodecError::Inconsistent)?
                    .require_verified(
                        &self.plan.authority,
                        &TaskFrameRole::Request {
                            stage: task.stage,
                            partition: task.partition,
                            task: task.task_id.clone(),
                        },
                        &task.exact_request,
                    )?;
                let index = OriginalTaskPartition {
                    issued: true,
                    ..old.clone()
                };
                vec![
                    SourceCell::Task(task.as_ref().clone()),
                    SourceCell::TaskPartition(index),
                ]
            }
            SourceTaskAction::FinishOriginal {
                terminal,
                original_operation,
                ..
            } => {
                let task = c.task.ok_or(CodecError::Inconsistent)?;
                c.partition
                    .ok_or(CodecError::Inconsistent)?
                    .require_task(task)?;
                let worker = c.worker.as_ref().ok_or(CodecError::Inconsistent)?;
                let role = TaskFrameRole::Winner {
                    stage: task.stage,
                    partition: task.partition,
                    task: task.task_id.clone(),
                };
                let proof = verified_task_frame(
                    &self.plan.authority,
                    &role,
                    worker.selected_signed_source_release,
                    original_operation,
                    &terminal.winner,
                )?;
                let mut cells = Vec::with_capacity(2);
                match c.selected_frame {
                    None => cells.push(SourceCell::TaskFrame(proof)),
                    Some(old) => {
                        old.require_verified(&self.plan.authority, &role, &terminal.winner)?;
                        if old.provider_authority_sha256 != proof.provider_authority_sha256 {
                            return Err(CodecError::Inconsistent);
                        }
                    }
                }
                cells.push(SourceCell::Task(task.complete(terminal.clone())?));
                cells
            }
            SourceTaskAction::Finish { terminal, .. } => {
                let task = c.task.ok_or(CodecError::Inconsistent)?;
                c.partition
                    .ok_or(CodecError::Inconsistent)?
                    .require_task(task)?;
                c.selected_frame
                    .ok_or(CodecError::Inconsistent)?
                    .require_verified(
                        &self.plan.authority,
                        &TaskFrameRole::Winner {
                            stage: task.stage,
                            partition: task.partition,
                            task: task.task_id.clone(),
                        },
                        &terminal.winner,
                    )?;
                vec![SourceCell::Task(task.complete(terminal.clone())?)]
            }
            SourceTaskAction::Elect { fingerprint } => {
                // Real original Java actor computes the actual v4 WriteCommitFingerprint
                // from the verified original write/authorization bytes and selected
                // unordered fragments. Deterministic apply independently closes the
                // complete selected original terminal roster; no raw bodies inline.
                let selected = elect_original_cohort(&self.plan, c.complete_roster)?;
                let cohort_sha256 = selected.commitment()?;
                let elected_fragments_sha256 = selected.fragments_sha256()?;
                let rows = selected.rows()?;
                vec![SourceCell::Journal(OriginalWriteJournal {
                    source: self.plan.source.lance()?.clone(),
                    execution_id: self.plan.execution.clone(),
                    principal: self.plan.principal.clone(),
                    owner_id: self.plan.owner.clone(),
                    owner_incarnation: self.plan.owner_incarnation.clone(),
                    fence: self.plan.fence,
                    fingerprint: *fingerprint,
                    authorization_receipt_sha256: self.plan.authorization_receipt_sha256,
                    elected_fragments_sha256,
                    elected_cohort_sha256: cohort_sha256,
                    elected_rows: rows,
                    source_hold_sha256: None,
                    source_hold_released: false,
                    state: WriteState::Pending,
                    finalization: None,
                })]
            }
            _ => return Err(CodecError::Inconsistent),
        };
        Ok(TaskCommandPlan {
            cells,
            entered_now: matches!(self.action, SourceTaskAction::Issue { .. }),
        })
    }
}

/// Exact immutable original source request/result frame role. A request is
/// reserved before any physical task issuance. Its provider version does
/// not exist until the original one-shot ACK.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskFrameRole {
    Logical,
    Request {
        stage: i32,
        partition: i32,
        task: String,
    },
    Winner {
        stage: i32,
        partition: i32,
        task: String,
    },
}
impl TaskFrameRole {
    pub fn tag(&self) -> u8 {
        match self {
            Self::Logical => 1,
            Self::Request { .. } => 2,
            Self::Winner { .. } => 3,
        }
    }
    pub fn task(&self) -> Option<(i32, i32, &str)> {
        match self {
            Self::Logical => None,
            Self::Request {
                stage,
                partition,
                task,
            }
            | Self::Winner {
                stage,
                partition,
                task,
            } => Some((*stage, *partition, task)),
        }
    }
    pub fn maximum(&self) -> u64 {
        if matches!(self, Self::Winner { .. }) {
            MAX_WINNER_FRAME_BYTES
        } else {
            MAX_INPUT_FRAME_BYTES
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(self.tag());
        if let Some((stage, partition, task)) = self.task() {
            if stage < 0 || partition < 0 {
                return Err(CodecError::Bounds);
            }
            p.extend(stage.to_be_bytes());
            p.extend(partition.to_be_bytes());
            st(p, task)?;
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let tag = r.u8()?;
        if tag == 1 {
            return Ok(Self::Logical);
        }
        let stage = r.u32()? as i32;
        let partition = r.u32()? as i32;
        let task = rs(r)?;
        let v = match tag {
            2 => Self::Request {
                stage,
                partition,
                task,
            },
            3 => Self::Winner {
                stage,
                partition,
                task,
            },
            _ => return Err(CodecError::Kind),
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalTaskFrame {
    pub owner: OriginalTaskOwner,
    pub role: TaskFrameRole,
    pub target: crate::object::ImmutableObjectTarget,
    pub provider_authority_sha256: Hash,
    pub phase: crate::source::input::FrameTransferPhase,
}
impl OriginalTaskFrame {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        self.role.append(p)?;
        self.target.append(p, self.role.maximum())?;
        nz(&self.provider_authority_sha256)?;
        p.extend(self.provider_authority_sha256);
        self.phase.append(p, &self.target, self.role.maximum())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let owner = OriginalTaskOwner::read(r)?;
        let role = TaskFrameRole::read(r)?;
        let target = crate::object::ImmutableObjectTarget::read(r, role.maximum())?;
        let provider_authority_sha256 = h(r)?;
        let phase = crate::source::input::FrameTransferPhase::read(r, role.maximum())?;
        let v = Self {
            owner,
            role,
            target,
            provider_authority_sha256,
            phase,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn require_verified(
        &self,
        owner: &OriginalTaskOwner,
        role: &TaskFrameRole,
        revision: &ImmutableObjectRef,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        if &self.owner != owner
            || &self.role != role
            || !matches!(&self.phase,crate::source::input::FrameTransferPhase::Verified{revision:actual,..} if actual==revision)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
impl crate::source::input::FrameProviderPolicy {
    pub fn require_task_target(
        &self,
        owner: &OriginalTaskOwner,
        role: &TaskFrameRole,
        target: &crate::object::ImmutableObjectTarget,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        owner.commitment()?;
        role.append(&mut Vec::new())?;
        target.validate(role.maximum())?;
        let task = role
            .task()
            .map(|(_, _, id)| crate::source::publication::hex(&sha(id.as_bytes())))
            .unwrap_or_else(|| "logical".into());
        let key = format!(
            "{}/{}/{}/{}/{}.pb",
            self.key_prefix,
            crate::source::publication::hex(&sha(owner.execution.as_bytes())),
            role.tag(),
            task,
            crate::source::publication::hex(&target.content_sha256)
        );
        if self.purpose_mask & (1u16 << role.tag()) == 0
            || target.provider != self.provider
            || target.scope_sha256 != self.scope_sha256
            || target.object_key != key
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskFrameAction {
    Reserve {
        target: crate::object::ImmutableObjectTarget,
    },
    Start,
    Ack {
        start_sha256: Hash,
        revision: ImmutableObjectRef,
    },
    Verify {
        start_sha256: Hash,
        revision: ImmutableObjectRef,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceTaskFrameIntent {
    pub owner: OriginalTaskOwner,
    pub role: TaskFrameRole,
    pub accepted_actor_certificate_sha256: Hash,
    pub action: TaskFrameAction,
}
impl SourceTaskFrameIntent {
    pub fn tag(&self) -> u8 {
        match self.action {
            TaskFrameAction::Reserve { .. } => 5,
            TaskFrameAction::Start => 6,
            TaskFrameAction::Ack { .. } => 7,
            TaskFrameAction::Verify { .. } => 8,
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        self.role.append(p)?;
        nz(&self.accepted_actor_certificate_sha256)?;
        p.extend(self.accepted_actor_certificate_sha256);
        p.push(self.tag());
        match &self.action {
            TaskFrameAction::Reserve { target } => target.append(p, self.role.maximum()),
            TaskFrameAction::Start => Ok(()),
            TaskFrameAction::Ack {
                start_sha256,
                revision,
            }
            | TaskFrameAction::Verify {
                start_sha256,
                revision,
            } => {
                nz(start_sha256)?;
                p.extend(start_sha256);
                revision.append(p, self.role.maximum())
            }
        }
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let owner = OriginalTaskOwner::read(r)?;
        let role = TaskFrameRole::read(r)?;
        let accepted_actor_certificate_sha256 = h(r)?;
        let action = match r.u8()? {
            5 => TaskFrameAction::Reserve {
                target: crate::object::ImmutableObjectTarget::read(r, role.maximum())?,
            },
            6 => TaskFrameAction::Start,
            7 => TaskFrameAction::Ack {
                start_sha256: h(r)?,
                revision: ImmutableObjectRef::read(r, role.maximum())?,
            },
            8 => TaskFrameAction::Verify {
                start_sha256: h(r)?,
                revision: ImmutableObjectRef::read(r, role.maximum())?,
            },
            _ => return Err(CodecError::Kind),
        };
        let v = Self {
            owner,
            role,
            accepted_actor_certificate_sha256,
            action,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
pub struct CurrentTaskFrame<'a> {
    pub current: &'a CurrentSourceTask<'a>,
    pub signed_source: &'a crate::source::stage::SignedSourceQualification,
    pub plan: Option<&'a OriginalSourceTaskPlan>,
    pub partition: Option<&'a OriginalTaskPartition>,
    pub task: Option<&'a OriginalSourceTask>,
    pub frame: Option<&'a OriginalTaskFrame>,
    pub journal: Option<&'a crate::source::publication::OriginalWriteJournal>,
}
impl SourceTaskFrameIntent {
    pub fn require_current(&self, c: &CurrentTaskFrame<'_>) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        c.current.require_owner(&self.owner)?;
        if self.accepted_actor_certificate_sha256 != self.owner.coordinator_certificate_sha256
            || c.signed_source.stable_scope_sha256
                != self
                    .owner
                    .source
                    .lance()?
                    .stable_scope(&self.owner.base_schema_sha256)?
        {
            return Err(CodecError::Inconsistent);
        }
        if let Some(f) = c.frame {
            if f.owner != self.owner
                || f.role != self.role
                || f.provider_authority_sha256 != c.signed_source.frame_authority_sha256
            {
                return Err(CodecError::Inconsistent);
            }
        }
        let target = match &self.action {
            TaskFrameAction::Reserve { target } => target,
            _ => &c.frame.ok_or(CodecError::Inconsistent)?.target,
        };
        c.signed_source
            .frame_provider
            .require_task_target(&self.owner, &self.role, target)?;
        if let Some((stage, partition, task_id)) = self.role.task() {
            let plan = c.plan.ok_or(CodecError::Inconsistent)?;
            if plan.authority != self.owner
                || plan.partitions.binary_search(&(stage, partition)).is_err()
            {
                return Err(CodecError::Inconsistent);
            }
            if let Some(index) = c.partition {
                if index.execution != self.owner.execution
                    || index.stage != stage
                    || index.partition != partition
                    || index.task_id != task_id
                    || index.plan_sha256 != plan.commitment()?
                {
                    return Err(CodecError::Inconsistent);
                }
            }
            if matches!(self.role, TaskFrameRole::Winner { .. }) {
                let t = c.task.ok_or(CodecError::Inconsistent)?;
                c.partition
                    .ok_or(CodecError::Inconsistent)?
                    .require_task(t)?;
                if t.task_id != task_id {
                    return Err(CodecError::Inconsistent);
                }
            }
        }
        Ok(())
    }
    pub fn plan_new(
        &self,
        c: &CurrentTaskFrame<'_>,
        operation: &[u8],
    ) -> Result<TaskCommandPlan, CodecError> {
        use crate::{source::input::FrameTransferPhase, source::publication::SourceCell};
        self.require_current(c)?;
        if c.journal.is_some() {
            return Err(CodecError::Inconsistent);
        }
        let mut cells = Vec::new();
        let next = match &self.action {
            TaskFrameAction::Reserve { target } if c.frame.is_none() => {
                match &self.role {
                    TaskFrameRole::Logical if c.plan.is_none() => {}
                    TaskFrameRole::Request {
                        stage,
                        partition,
                        task,
                    } if c.partition.is_none() && c.task.is_none() => {
                        let plan = c.plan.ok_or(CodecError::Inconsistent)?;
                        cells.push(SourceCell::TaskPartition(OriginalTaskPartition {
                            execution: self.owner.execution.clone(),
                            stage: *stage,
                            partition: *partition,
                            task_id: task.clone(),
                            plan_sha256: plan.commitment()?,
                            issued: false,
                        }));
                    }
                    TaskFrameRole::Winner { .. }
                        if c.task.is_some_and(|t| t.terminal.is_none()) => {}
                    _ => return Err(CodecError::Inconsistent),
                }
                OriginalTaskFrame {
                    owner: self.owner.clone(),
                    role: self.role.clone(),
                    target: target.clone(),
                    provider_authority_sha256: c.signed_source.frame_authority_sha256,
                    phase: FrameTransferPhase::Reserved,
                }
            }
            TaskFrameAction::Start => {
                let f = c.frame.ok_or(CodecError::Inconsistent)?;
                opaque(operation)?;
                let mut digest = Sha256::new();
                digest.update(b"PANGROVA-META-ORIGINAL-TASK-FRAME-START-V17\0");
                digest.update(self.owner.commitment()?);
                let mut role = Vec::new();
                self.role.append(&mut role)?;
                digest.update(role);
                digest.update(operation);
                OriginalTaskFrame {
                    phase: f.phase.start(digest.finalize().into())?,
                    ..f.clone()
                }
            }
            TaskFrameAction::Ack {
                start_sha256,
                revision,
            } => {
                let f = c.frame.ok_or(CodecError::Inconsistent)?;
                OriginalTaskFrame {
                    phase: f.phase.ack(*start_sha256, revision.clone())?,
                    ..f.clone()
                }
            }
            TaskFrameAction::Verify {
                start_sha256,
                revision,
            } => {
                let f = c.frame.ok_or(CodecError::Inconsistent)?;
                OriginalTaskFrame {
                    phase: f.phase.verify(*start_sha256, revision)?,
                    ..f.clone()
                }
            }
            _ => return Err(CodecError::Inconsistent),
        };
        next.append(&mut Vec::new())?;
        cells.push(SourceCell::TaskFrame(next));
        Ok(TaskCommandPlan {
            cells,
            entered_now: matches!(self.action, TaskFrameAction::Start),
        })
    }
}
#[cfg(test)]
mod native_task_owner_tests {
    use super::*;
    use crate::{
        managed::format::{
            ManagedFormat, ManagedFormatHead, ManagedFormatIdentity, PaimonHead,
            PaimonReferenceRevision,
        },
        object::ObjectProvider,
        source::acl::TableIdentity,
    };
    #[test]
    fn native_seed_task_zero_version_exact_pointer_not_lance() {
        let identity = ManagedFormatIdentity {
            table: TableIdentity {
                tenant: "tenant".into(),
                catalog: "native".into(),
                schema: "db".into(),
                table: "t".into(),
            },
            deployment_incarnation: "catalog".into(),
            deployment_revision: 1,
            table_uuid: [7; 16],
            table_root: "s3://bucket/db/t".into(),
            storage_namespace_sha256: [8; 32],
            native_catalog_namespace_id: b"original-sdk".to_vec(),
        };
        let head = ManagedFormatHead::Paimon(PaimonHead {
            identity: identity.clone(),
            head_revision: 1,
            reference_revision: PaimonReferenceRevision::from_sequence(1).unwrap(),
            snapshot_id: 0,
            schema_id: 0,
            schema_fingerprint: [9; 32],
            initial_schema: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [8; 32],
                object_key: "db/t/schema/schema-0".into(),
                version_id: "v1".into(),
                size_bytes: 10,
                content_sha256: [10; 32],
            },
            accepted: None,
        });
        let owner = OriginalTaskOwner {
            source: OriginalTaskSource::ManagedNative {
                format: ManagedFormat::Paimon,
                identity: Box::new(identity),
                head_sha256: head.commitment().unwrap(),
                declaration_sha256: [11; 32],
            },
            execution_scope: crate::root::directory::EXECUTION_OWNER_SCOPE.to_vec(),
            execution: "execution".into(),
            principal: "principal".into(),
            owner: "coord".into(),
            owner_incarnation: "one".into(),
            fence: 1,
            coordinator_certificate_sha256: [12; 32],
            coordinator_enrollment_revision: 1,
            query_admission_sha256: [13; 32],
            authorization_receipt_sha256: [14; 32],
            base_head_revision: 1,
            base_version: 0,
            base_schema_sha256: [9; 32],
        };
        let mut bytes = Vec::new();
        owner.append(&mut bytes).unwrap();
        let mut r = Cursor::new(&bytes);
        assert_eq!(OriginalTaskOwner::read(&mut r).unwrap(), owner);
        r.finish().unwrap();
        owner.require_native_head(&head, [9; 32], [11; 32]).unwrap();
        assert!(owner.source.lance().is_err());
        assert!(owner
            .require_native_head(&head, [15; 32], [11; 32])
            .is_err());
        assert!(owner.require_native_head(&head, [9; 32], [15; 32]).is_err());
        let mut wrong = owner;
        wrong.base_version = 1;
        assert!(wrong.require_native_head(&head, [9; 32], [11; 32]).is_err());
    }
}
