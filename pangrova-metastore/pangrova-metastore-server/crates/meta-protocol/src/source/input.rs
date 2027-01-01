//! The elected cohort precedes the grant-dependent native request. Persist
//! only the exact immutable request reference after verified original IO.
use crate::{
    index::Hash,
    object::ImmutableObjectRef,
    object::transfer::{OriginalAction, OriginalTransferCuts, OriginalTransferPhase},
    source::prepare::OriginalPublicationAllocation,
    source::stage::{OriginalStageIssue, StageWorker},
    storage::PersistedLogId,
    storage::{CodecError, Cursor},
};
use sha2::{Digest, Sha256};
pub const MAX_INPUT_FRAME_BYTES: u64 = 16 * 1024 * 1024;
fn nz(h: &Hash) -> Result<(), CodecError> {
    if h == &[0; 32] {
        Err(CodecError::Inconsistent)
    } else {
        Ok(())
    }
}
fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ElectedWinnerSummary {
    pub stage: i32,
    pub partition: i32,
    pub attempt_sha256: Hash,
    pub issued_sha256: Hash,
    pub fragment_sha256: Hash,
    pub rows: u64,
    pub bytes: u64,
    pub objects: u32,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalElectedCohort {
    pub logical_allocation_sha256: Hash,
    pub winners: Vec<ElectedWinnerSummary>,
}
impl OriginalElectedCohort {
    pub fn fragments_sha256(&self) -> Result<Hash, CodecError> {
        self.commitment()?;
        let mut fragments = self
            .winners
            .iter()
            .map(|w| w.fragment_sha256)
            .collect::<Vec<_>>();
        fragments.sort_unstable();
        let mut sha = Sha256::new();
        sha.update(b"PANGROVA-META-ORIGINAL-ELECTED-FRAGMENTS-V17\0");
        sha.update((fragments.len() as u32).to_be_bytes());
        for digest in fragments {
            sha.update(digest);
        }
        Ok(sha.finalize().into())
    }
    pub fn rows(&self) -> Result<u64, CodecError> {
        self.commitment()?;
        Ok(self.winners.iter().map(|v| v.rows).sum())
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        nz(&self.logical_allocation_sha256)?;
        if self.winners.is_empty() || self.winners.len() > 256 {
            return Err(CodecError::Bounds);
        }
        let mut p = b"PANGROVA-META-ORIGINAL-ELECTED-COHORT-V17\0".to_vec();
        p.extend(self.logical_allocation_sha256);
        p.extend((self.winners.len() as u32).to_be_bytes());
        let (mut last, mut rows, mut bytes, mut objects) = (None, 0u64, 0u64, 0u32);
        for w in &self.winners {
            let key = (w.stage, w.partition);
            if w.stage < 0
                || w.partition < 0
                || last.is_some_and(|x| x >= key)
                || w.rows == 0
                || w.bytes == 0
                || w.objects == 0
            {
                return Err(CodecError::Inconsistent);
            }
            last = Some(key);
            p.extend(w.stage.to_be_bytes());
            p.extend(w.partition.to_be_bytes());
            for h in [&w.attempt_sha256, &w.issued_sha256, &w.fragment_sha256] {
                nz(h)?;
                p.extend(h);
            }
            p.extend(w.rows.to_be_bytes());
            p.extend(w.bytes.to_be_bytes());
            p.extend(w.objects.to_be_bytes());
            rows = rows.checked_add(w.rows).ok_or(CodecError::Bounds)?;
            bytes = bytes.checked_add(w.bytes).ok_or(CodecError::Bounds)?;
            objects = objects.checked_add(w.objects).ok_or(CodecError::Bounds)?;
        }
        if rows > 4096 || bytes > 256 * 1024 * 1024 || objects > 256 {
            return Err(CodecError::Bounds);
        }
        Ok(Sha256::digest(p).into())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalStageInputFrame {
    pub fingerprint: Hash,
    pub allocation_sha256: Hash,
    pub cohort_sha256: Hash,
    pub exact_frame: ImmutableObjectRef,
    pub producer: StageWorker,
    pub transaction_uuid: [u8; 16],
    pub timestamp_nanos: u64,
    pub stage_bytes: u64,
    pub metadata_bytes: u64,
    pub rows: u64,
}
impl OriginalStageInputFrame {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        for h in [
            &self.fingerprint,
            &self.allocation_sha256,
            &self.cohort_sha256,
        ] {
            nz(h)?;
            p.extend(h);
        }
        self.exact_frame.append(p, MAX_INPUT_FRAME_BYTES)?;
        self.producer.append(p)?;
        if self.transaction_uuid == [0; 16]
            || self.timestamp_nanos == 0
            || self.stage_bytes == 0
            || self.stage_bytes > 256 * 1024 * 1024
            || !(64 * 1024..=8 * 1024 * 1024).contains(&self.metadata_bytes)
            || !(1..=4096).contains(&self.rows)
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.transaction_uuid);
        for v in [
            self.timestamp_nanos,
            self.stage_bytes,
            self.metadata_bytes,
            self.rows,
        ] {
            p.extend(v.to_be_bytes());
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            fingerprint: hash(r)?,
            allocation_sha256: hash(r)?,
            cohort_sha256: hash(r)?,
            exact_frame: ImmutableObjectRef::read(r, MAX_INPUT_FRAME_BYTES)?,
            producer: StageWorker::read(r)?,
            transaction_uuid: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            timestamp_nanos: r.u64()?,
            stage_bytes: r.u64()?,
            metadata_bytes: r.u64()?,
            rows: r.u64()?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn require_issue(
        &self,
        a: &OriginalPublicationAllocation,
        i: &OriginalStageIssue,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        if self.fingerprint != a.fingerprint
            || self.allocation_sha256 != a.commitment()?
            || self.cohort_sha256 != a.elected_cohort_sha256
            || self.rows != a.elected_rows
            || self.allocation_sha256 != i.allocation_sha256
            || self.exact_frame.content_sha256 != i.request_sha256
            || self.producer != i.producer
            || self.transaction_uuid != i.transaction_uuid
            || self.timestamp_nanos != i.timestamp_nanos
            || self.stage_bytes != i.stage_bytes
            || self.metadata_bytes != i.metadata_bytes
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

/// Verify the sole generated original request bytes against previously
/// elected, independently selected original task receipts. The returned
/// frame is evidence only; durable original transfer VERIFY must still
/// attest the same exact immutable revision, not a caller supplied URI.
pub fn verify_original_frame(
    a: &OriginalPublicationAllocation,
    head: &crate::source::publication::SourceHead,
    catalog: &crate::source::catalog::CatalogDescriptor,
    selected: &OriginalElectedCohort,
    issue: &OriginalStageIssue,
    exact_frame: ImmutableObjectRef,
    raw: &[u8],
) -> Result<OriginalStageInputFrame, CodecError> {
    use meta_capability::original_v2::pangrova::protocol::v2::{
        Checksum, LanceBlobStageInputRequest,
    };
    use prost::Message;
    if raw.is_empty() || raw.len() as u64 > MAX_INPUT_FRAME_BYTES {
        return Err(CodecError::Bounds);
    }
    let v = LanceBlobStageInputRequest::decode(raw).map_err(|_| CodecError::NonCanonical)?;
    if v.encode_to_vec() != raw {
        return Err(CodecError::NonCanonical);
    }
    let cohort = selected.commitment()?;
    let digest: Hash = Sha256::digest(raw).into();
    exact_frame.validate(MAX_INPUT_FRAME_BYTES)?;
    if exact_frame.content_sha256 != digest
        || exact_frame.size_bytes != raw.len() as i64
        || issue.request_sha256 != digest
        || v.publication_intent_sha256 != a.fingerprint
        || v.transaction_uuid != issue.transaction_uuid
        || v.timestamp_nanos != issue.timestamp_nanos
        || v.stage_bytes != issue.stage_bytes
        || v.metadata_bytes != issue.metadata_bytes
        || v.rows != a.elected_rows
        || v.closure_profile != 2
        || cohort != a.elected_cohort_sha256
    {
        return Err(CodecError::Inconsistent);
    }
    crate::source::stage::observation::require_original_base(
        a,
        head,
        catalog,
        v.append_base.as_ref(),
        v.create_reservation.as_ref(),
    )?;
    let alloc = v.allocation.as_ref().ok_or(CodecError::Inconsistent)?;
    let matches = |c: Option<&Checksum>, h: &Hash| {
        c.is_some_and(|c| c.algorithm == 1 && c.digest == h.as_slice())
    };
    let alloc_digest: Hash = Sha256::digest(alloc.encode_to_vec()).into();
    let layout_digest: Hash = Sha256::digest(&alloc.logical_schema_ipc).into();
    if alloc_digest != selected.logical_allocation_sha256
        || alloc.write_id.is_empty()
        || alloc.generation.is_empty()
        || alloc.write_column_names.is_empty()
        || alloc.logical_schema_ipc.is_empty()
        || !matches(
            alloc.dataset_schema_fence_sha256.as_ref(),
            &a.base_schema_sha256,
        )
        || !matches(alloc.logical_schema_sha256.as_ref(), &layout_digest)
        || alloc.retained_file.is_some()
            && crate::source::task::retained::file_digest(head, alloc, &a.execution_id).is_err()
        || alloc.retained_media.as_ref().is_some_and(|m|alloc.maximum_rows!=1
            || !alloc.write_column_names.contains(&m.destination_column)
            || crate::source::task::retained::Media::from_selection(head,m,&a.execution_id).is_err())
        || alloc.maximum_rows < a.elected_rows
        || alloc.maximum_rows > 4096
        || alloc.maximum_object_bytes == 0
        || alloc.maximum_object_bytes > 64 * 1024 * 1024 - 64 * 1024
        || alloc.maximum_total_bytes < alloc.maximum_object_bytes
        || alloc.maximum_total_bytes > 256 * 1024 * 1024
        || alloc.maximum_objects == 0
        || alloc.maximum_objects > 256
        || v.winners.len() != selected.winners.len()
    {
        return Err(CodecError::Inconsistent);
    }
    let (mut rows, mut bytes, mut objects) = (0u64, 0u64, 0u32);
    let (mut ids, mut uris) = (
        std::collections::BTreeSet::new(),
        std::collections::BTreeSet::new(),
    );
    for (f, w) in v.winners.iter().zip(&selected.winners) {
        let actual = verify_original_winner(&a.execution_id, alloc, f, &mut ids, &mut uris)?;
        if &actual != w {
            return Err(CodecError::Inconsistent);
        }
        let (fr, fb) = (actual.rows, actual.bytes);
        rows = rows.checked_add(fr).ok_or(CodecError::Bounds)?;
        bytes = bytes.checked_add(fb).ok_or(CodecError::Bounds)?;
        objects = objects.checked_add(w.objects).ok_or(CodecError::Bounds)?;
    }
    let retained_bytes = if let Some(file) = &alloc.retained_file {
        file.revision.as_ref().and_then(|r| r.size_bytes).ok_or(CodecError::Inconsistent)?
    } else {
        alloc.retained_media.as_ref().map_or(0, |m| m.range_length)
    };
    if rows != v.rows
        || retained_bytes > 0 && (rows != 1 || v.winners.len() != 1
            || bytes.checked_add(retained_bytes).is_none_or(|total| total > issue.stage_bytes))
        || bytes != v.input_object_bytes
        || bytes > alloc.maximum_total_bytes
        || objects > alloc.maximum_objects
    {
        return Err(CodecError::Inconsistent);
    }
    let frame = OriginalStageInputFrame {
        fingerprint: a.fingerprint,
        allocation_sha256: a.commitment()?,
        cohort_sha256: cohort,
        exact_frame,
        producer: issue.producer.clone(),
        transaction_uuid: issue.transaction_uuid,
        timestamp_nanos: issue.timestamp_nanos,
        stage_bytes: issue.stage_bytes,
        metadata_bytes: issue.metadata_bytes,
        rows,
    };
    frame.require_issue(a, issue)?;
    Ok(frame)
}

/// One original generated fragment decoder/check shared by independent task
/// completion and stage frame verification. No alternate storage receipt parser.
pub fn verify_original_winner<'a>(
    execution: &str,
    alloc: &meta_capability::original_v2::pangrova::protocol::v2::OriginalArrowInputAllocation,
    f: &'a meta_capability::original_v2::pangrova::protocol::v2::LanceOriginalArrowInputFragment,
    ids: &mut std::collections::BTreeSet<&'a str>,
    uris: &mut std::collections::BTreeSet<&'a str>,
) -> Result<ElectedWinnerSummary, CodecError> {
    use meta_capability::original_v2::pangrova::protocol::v2::Checksum;
    use prost::Message;
    let matches = |c: Option<&Checksum>, h: &Hash| {
        c.is_some_and(|c| c.algorithm == 1 && c.digest == h.as_slice())
    };
    let alloc_digest: Hash = Sha256::digest(alloc.encode_to_vec()).into();
    let attempt = f.task_attempt.as_ref().ok_or(CodecError::Inconsistent)?;
    let issued = f.issued_task.as_ref().ok_or(CodecError::Inconsistent)?;
    let authority = issued
        .storage_authority
        .as_ref()
        .ok_or(CodecError::Inconsistent)?;
    let attempt_digest: Hash =
        Sha256::digest(crate::source::task::canonical_attempt(attempt)).into();
    let issued_digest: Hash = Sha256::digest(issued.encode_to_vec()).into();
    let fragment_digest: Hash = Sha256::digest(f.encode_to_vec()).into();
    if f.contract_version != 1
        || attempt.query_or_job_id != execution
        || f.objects.is_empty()
        || f.rows_written == 0
        || f.input_bytes == 0
        || f.rows_written > alloc.maximum_rows
        || f.input_bytes > alloc.maximum_total_bytes
        || attempt.task_id.is_empty()
        || issued.task_attempt.as_ref() != Some(attempt)
        || !matches(f.allocation_sha256.as_ref(), &issued_digest)
        || !matches(issued.logical_allocation_sha256.as_ref(), &alloc_digest)
        || issued.object_uris.len() < f.objects.len()
    {
        return Err(CodecError::Inconsistent);
    }
    let (mut fr, mut fb) = (0u64, 0u64);
    for (ordinal, o) in f.objects.iter().enumerate() {
        let exact = o.exact_revision.as_ref().ok_or(CodecError::Inconsistent)?;
        let c = o.checksum.as_ref().ok_or(CodecError::Inconsistent)?;
        let oss = authority.exact_revision_provider == 2 && !authority.require_s3_version;
        let s3 = authority.exact_revision_provider == 0 && authority.require_s3_version;
        let key = o
            .opaque_uri
            .strip_prefix(if oss { "oss://" } else { "s3://" })
            .and_then(|uri| uri.split_once('/').map(|(_, key)| key))
            .ok_or(CodecError::Inconsistent)?;
        if (!oss && !s3)
            || !o
                .opaque_uri
                .starts_with(&format!("{}/", authority.root_uri))
            || exact.object_key != key
            || (s3 && o.s3_version_id != exact.version_id)
            || (oss && !o.s3_version_id.is_empty())
        {
            return Err(CodecError::Inconsistent);
        }
        if o.object_id.is_empty()
            || !ids.insert(o.object_id.as_str())
            || !uris.insert(o.opaque_uri.as_str())
            || o.opaque_uri != issued.object_uris[ordinal]
            || o.ordinal != ordinal as u32
            || o.object_role != "TABULAR_DATA"
            || o.source_object_id != attempt.task_id
            || o.scope != 2
            || !o.encryption_key_ref.is_empty()
            || o.row_count == 0
            || o.size_bytes == 0
            || o.size_bytes > alloc.maximum_object_bytes
            || exact.provider != if oss { 2 } else { 1 }
            || exact.scope_sha256 != authority.exact_revision_scope_sha256
            || exact.size_bytes != Some(o.size_bytes)
            || exact.object_key.is_empty()
            || exact.version_id.is_empty()
            || exact.version_id == "null"
            || c.algorithm != 1
            || c.digest.len() != 32
            || c.digest.iter().all(|x| *x == 0)
        {
            return Err(CodecError::Inconsistent);
        }
        fr = fr.checked_add(o.row_count).ok_or(CodecError::Bounds)?;
        fb = fb.checked_add(o.size_bytes).ok_or(CodecError::Bounds)?;
    }
    if fr != f.rows_written || fb != f.input_bytes {
        return Err(CodecError::Inconsistent);
    }
    Ok(ElectedWinnerSummary {
        stage: attempt.stage_id,
        partition: attempt.partition_id,
        attempt_sha256: attempt_digest,
        issued_sha256: issued_digest,
        fragment_sha256: fragment_digest,
        rows: fr,
        bytes: fb,
        objects: u32::try_from(f.objects.len()).map_err(|_| CodecError::Bounds)?,
    })
}

/// The original signed source qualification also explicitly delegates this
/// canonical immutable frame namespace. Never derive this from a dataset URI.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FrameProviderPolicy {
    pub provider: crate::object::ObjectProvider,
    pub scope_sha256: Hash,
    pub key_prefix: String,
    pub purpose_mask: u16,
}
impl FrameProviderPolicy {
    /// Only explicit source policy can opt into task-window originals.
    pub const TASK_WINDOW_PURPOSE: u16 = 32;
    pub(crate) fn allowed_purposes(mask: u16) -> bool {
        (1..=1023).contains(&mask)
    }
    pub fn require_task_roster(
        &self,
        tenant: &str,
        execution: &str,
        roster: &crate::object::ImmutableObjectRef,
    ) -> Result<(), CodecError> {
        use crate::source::publication::hex;
        use sha2::{Digest, Sha256};
        self.append(&mut Vec::new())?;
        roster.validate(64 * 1024)?;
        let key = format!(
            "{}/task-window/{}/{}/roster/{}.pb",
            self.key_prefix,
            hex(&Sha256::digest(tenant.as_bytes()).into()),
            hex(&Sha256::digest(execution.as_bytes()).into()),
            hex(&roster.content_sha256)
        );
        if self.purpose_mask & Self::TASK_WINDOW_PURPOSE == 0
            || self.provider != roster.provider
            || self.scope_sha256 != roster.scope_sha256
            || roster.object_key != key
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if !Self::allowed_purposes(self.purpose_mask)
            || self.key_prefix.is_empty()
            || self.key_prefix.len() > 800
            || self
                .key_prefix
                .split('/')
                .any(|part| part.is_empty() || part == "." || part == "..")
            || !self
                .key_prefix
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.' | b'='))
        {
            return Err(CodecError::Inconsistent);
        }
        nz(&self.scope_sha256)?;
        p.push(self.provider as u8);
        p.extend(self.scope_sha256);
        // Zero is not an authorized policy. It marks the canonical wide form.
        if let Ok(byte) = u8::try_from(self.purpose_mask) {
            p.push(byte);
        } else {
            p.push(0);
            p.extend(self.purpose_mask.to_be_bytes());
        }
        crate::command::framed(p, self.key_prefix.as_bytes())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let provider = crate::object::ObjectProvider::read(r)?;
        let scope_sha256 = hash(r)?;
        let purpose_mask = match r.u8()? {
            0 => {
                let wide = r.u16()?;
                if wide <= 255 {
                    return Err(CodecError::NonCanonical);
                }
                wide
            }
            low => u16::from(low),
        };
        let key_prefix =
            String::from_utf8(crate::command::read_frame(r, 800)?).map_err(|_| CodecError::Utf8)?;
        let v = Self {
            provider,
            scope_sha256,
            key_prefix,
            purpose_mask,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn require_target(
        &self,
        fingerprint: &Hash,
        expected: &crate::object::ImmutableObjectTarget,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        expected.validate(MAX_INPUT_FRAME_BYTES)?;
        nz(fingerprint)?;
        let key = format!(
            "{}/{}/{}.pb",
            self.key_prefix,
            crate::source::publication::hex(fingerprint),
            crate::source::publication::hex(&expected.content_sha256)
        );
        if self.purpose_mask & 1 == 0
            || expected.provider != self.provider
            || expected.scope_sha256 != self.scope_sha256
            || expected.object_key != key
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
/// Persist a one-shot frame transfer before any physical SDK write. A
/// START without an exact durable ACK remains unknown; no re-entry is legal.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FrameTransferPhase {
    Reserved,
    Started {
        start_sha256: Hash,
    },
    Acknowledged {
        start_sha256: Hash,
        revision: ImmutableObjectRef,
    },
    Verified {
        start_sha256: Hash,
        revision: ImmutableObjectRef,
    },
}
impl FrameTransferPhase {
    pub(crate) fn chronology(&self) -> OriginalTransferPhase {
        match self {
            FrameTransferPhase::Reserved => OriginalTransferPhase::Reserved,
            FrameTransferPhase::Started { .. } => OriginalTransferPhase::Started,
            FrameTransferPhase::Acknowledged { .. } => OriginalTransferPhase::Acknowledged,
            FrameTransferPhase::Verified { .. } => OriginalTransferPhase::Verified,
        }
    }

    pub(crate) fn advance_original(
        &self,
        cuts: OriginalTransferCuts,
        action: &OriginalAction,
        operation_sha256: Hash,
        applied: PersistedLogId,
        target: &crate::object::ImmutableObjectTarget,
        maximum: u64,
    ) -> Result<(Self, OriginalTransferCuts), CodecError> {
        let (phase, cuts) = match action {
            OriginalAction::Start => (self.start(operation_sha256)?, cuts.started(applied)?),
            OriginalAction::Ack(proof) => {
                target.require_matches(&proof.revision, maximum)?;
                (
                    self.ack(proof.start_sha256, proof.revision.clone())?,
                    cuts.acknowledged(applied)?,
                )
            }
            OriginalAction::Verify(proof) => (
                self.verify(proof.start_sha256, &proof.revision)?,
                cuts.verified(applied)?,
            ),
            _ => return Err(CodecError::Inconsistent),
        };
        Ok((phase, cuts))
    }

    pub(crate) fn append(
        &self,
        p: &mut Vec<u8>,
        target: &crate::object::ImmutableObjectTarget,
        max: u64,
    ) -> Result<(), CodecError> {
        match self {
            Self::Reserved => p.push(1),
            Self::Started { start_sha256 } => {
                p.push(2);
                nz(start_sha256)?;
                p.extend(start_sha256);
            }
            Self::Acknowledged {
                start_sha256,
                revision,
            }
            | Self::Verified {
                start_sha256,
                revision,
            } => {
                p.push(if matches!(self, Self::Acknowledged { .. }) {
                    3
                } else {
                    4
                });
                nz(start_sha256)?;
                p.extend(start_sha256);
                target.require_matches(revision, max)?;
                revision.append(p, max)?;
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>, max: u64) -> Result<Self, CodecError> {
        Ok(match r.u8()? {
            1 => Self::Reserved,
            2 => Self::Started {
                start_sha256: hash(r)?,
            },
            3 => Self::Acknowledged {
                start_sha256: hash(r)?,
                revision: ImmutableObjectRef::read(r, max)?,
            },
            4 => Self::Verified {
                start_sha256: hash(r)?,
                revision: ImmutableObjectRef::read(r, max)?,
            },
            _ => return Err(CodecError::Kind),
        })
    }
    pub fn number(&self) -> u8 {
        match self {
            Self::Reserved => 1,
            Self::Started { .. } => 2,
            Self::Acknowledged { .. } => 3,
            Self::Verified { .. } => 4,
        }
    }
    pub fn start(&self, digest: Hash) -> Result<Self, CodecError> {
        if *self != Self::Reserved {
            return Err(CodecError::Inconsistent);
        }
        nz(&digest)?;
        Ok(Self::Started {
            start_sha256: digest,
        })
    }
    pub fn ack(&self, start: Hash, revision: ImmutableObjectRef) -> Result<Self, CodecError> {
        if *self
            != (Self::Started {
                start_sha256: start,
            })
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(Self::Acknowledged {
            start_sha256: start,
            revision,
        })
    }
    pub fn verify(&self, start: Hash, revision: &ImmutableObjectRef) -> Result<Self, CodecError> {
        if *self
            != (Self::Acknowledged {
                start_sha256: start,
                revision: revision.clone(),
            })
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(Self::Verified {
            start_sha256: start,
            revision: revision.clone(),
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalFrameTransfer {
    pub fingerprint: Hash,
    pub allocation_sha256: Hash,
    pub cohort_sha256: Hash,
    pub stage_issue: OriginalStageIssue,
    pub target: crate::object::ImmutableObjectTarget,
    pub provider_authority_sha256: Hash,
    pub phase: FrameTransferPhase,
}
impl OriginalFrameTransfer {
    pub fn phase_number(&self) -> u8 {
        self.phase.number()
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        for h in [
            &self.fingerprint,
            &self.allocation_sha256,
            &self.cohort_sha256,
        ] {
            nz(h)?;
            p.extend(h);
        }
        self.target.append(p, MAX_INPUT_FRAME_BYTES)?;
        self.stage_issue.append(p)?;
        nz(&self.provider_authority_sha256)?;
        p.extend(self.provider_authority_sha256);
        if self.stage_issue.allocation_sha256 != self.allocation_sha256
            || self.stage_issue.request_sha256 != self.target.content_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        self.phase.append(p, &self.target, MAX_INPUT_FRAME_BYTES)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let fingerprint = hash(r)?;
        let allocation_sha256 = hash(r)?;
        let cohort_sha256 = hash(r)?;
        let target = crate::object::ImmutableObjectTarget::read(r, MAX_INPUT_FRAME_BYTES)?;
        let stage_issue = OriginalStageIssue::read(r)?;
        let provider_authority_sha256 = hash(r)?;
        let phase = FrameTransferPhase::read(r, MAX_INPUT_FRAME_BYTES)?;
        let v = Self {
            fingerprint,
            allocation_sha256,
            cohort_sha256,
            target,
            stage_issue,
            provider_authority_sha256,
            phase,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn require_allocation(&self, a: &OriginalPublicationAllocation) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        if self.fingerprint != a.fingerprint
            || self.allocation_sha256 != a.commitment()?
            || self.cohort_sha256 != a.elected_cohort_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn start(&self, operation: &[u8]) -> Result<Self, CodecError> {
        if self.phase != FrameTransferPhase::Reserved {
            return Err(CodecError::Inconsistent);
        }
        crate::command::opaque(operation)?;
        let mut sha = Sha256::new();
        sha.update(b"PANGROVA-META-ORIGINAL-INPUT-FRAME-START-V17\0");
        sha.update(self.fingerprint);
        sha.update(operation);
        let next = Self {
            phase: self.phase.start(sha.finalize().into())?,
            ..self.clone()
        };
        next.append(&mut Vec::new())?;
        Ok(next)
    }
    pub fn acknowledge(
        &self,
        start: Hash,
        revision: ImmutableObjectRef,
    ) -> Result<Self, CodecError> {
        if self.phase
            != (FrameTransferPhase::Started {
                start_sha256: start,
            })
        {
            return Err(CodecError::Inconsistent);
        }
        let next = Self {
            phase: self.phase.ack(start, revision)?,
            ..self.clone()
        };
        next.append(&mut Vec::new())?;
        Ok(next)
    }
    /// The verifier receives actual original immutable readback evidence
    /// from a separately selected trusted provider actor; its raw bytes are
    /// not embedded in the Raft command. No VERIFY from START alone.
    pub fn verify(&self, start: Hash, frame: &OriginalStageInputFrame) -> Result<Self, CodecError> {
        if self.phase
            != (FrameTransferPhase::Acknowledged {
                start_sha256: start,
                revision: frame.exact_frame.clone(),
            })
            || self.fingerprint != frame.fingerprint
            || self.allocation_sha256 != frame.allocation_sha256
            || self.cohort_sha256 != frame.cohort_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        let next = Self {
            phase: self.phase.verify(start, &frame.exact_frame)?,
            ..self.clone()
        };
        next.append(&mut Vec::new())?;
        Ok(next)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::object::{ImmutableObjectTarget, ObjectProvider};
    #[test]
    fn materialization_purpose_has_one_canonical_encoding_and_no_implicit_upper_bits() {
        let mut policy = FrameProviderPolicy {
            provider: ObjectProvider::S3,
            scope_sha256: [1; 32],
            key_prefix: "private".into(),
            purpose_mask: 15,
        };
        for mask in [15, 31, 127, 255, 271, 511, 512, 527, 1023] {
            policy.purpose_mask = mask;
            let mut encoded = Vec::new();
            policy.append(&mut encoded).unwrap();
            let mut r = Cursor::new(&encoded);
            assert_eq!(FrameProviderPolicy::read(&mut r).unwrap(), policy);
            assert_eq!(encoded[33], if mask <= 255 { mask as u8 } else { 0 });
            if mask <= 255 {
                encoded.splice(33..34, [0, 0, mask as u8]);
                assert!(FrameProviderPolicy::read(&mut Cursor::new(&encoded)).is_err());
            } else {
                encoded[34] |= 4;
                assert!(FrameProviderPolicy::read(&mut Cursor::new(&encoded)).is_err());
            }
        }
        for mask in [0, 1024, 1039, u16::MAX] {
            policy.purpose_mask = mask;
            assert!(policy.append(&mut Vec::new()).is_err());
        }
    }

    #[test]
    fn durable_start_unknown_never_reenters_or_verifies_without_exact_ack() {
        let target = ImmutableObjectTarget {
            provider: ObjectProvider::S3,
            scope_sha256: [1; 32],
            object_key: "private/immutable.pb".into(),
            size_bytes: 123,
            content_sha256: [2; 32],
        };
        let worker = StageWorker {
            fence: crate::worker::WorkerFence {
                identity: crate::worker::WorkerIdentity {
                    worker_id: "worker".into(),
                    admission_domain_id: "00000000-0000-0000-0000-000000000001".into(),
                    incarnation_id: "00000000-0000-0000-0000-000000000002".into(),
                },
                generation: 1,
                token: 1,
            },
            certificate_sha256: [1; 32],
            enrollment_revision: 1,
            registration_revision: 1,
        };
        let stage_issue = OriginalStageIssue {
            allocation_sha256: [4; 32],
            producer: worker,
            signed_release_sha256: [8; 32],
            invocation_id: "stage".into(),
            request_sha256: target.content_sha256,
            transaction_uuid: [1; 16],
            timestamp_nanos: 1,
            stage_bytes: 1024,
            metadata_bytes: 64 * 1024,
        };
        let state = OriginalFrameTransfer {
            fingerprint: [3; 32],
            allocation_sha256: [4; 32],
            cohort_sha256: [5; 32],
            target: target.clone(),
            stage_issue,
            provider_authority_sha256: [9; 32],
            phase: FrameTransferPhase::Reserved,
        };
        let started = state.start(b"op-1").unwrap();
        assert!(started.start(b"op-1").is_err());
        assert!(started.start(b"op-2").is_err());
        let FrameTransferPhase::Started { start_sha256 } = started.phase else {
            panic!()
        };
        let mut ref1 = ImmutableObjectRef {
            provider: target.provider,
            scope_sha256: target.scope_sha256,
            object_key: target.object_key.clone(),
            version_id: "v1".into(),
            size_bytes: target.size_bytes,
            content_sha256: target.content_sha256,
        };
        assert!(started.acknowledge([8; 32], ref1.clone()).is_err());
        ref1.content_sha256 = [9; 32];
        assert!(started.acknowledge(start_sha256, ref1.clone()).is_err());
        ref1.content_sha256 = target.content_sha256;
        let ack = started.acknowledge(start_sha256, ref1).unwrap();
        let mut p = Vec::new();
        ack.append(&mut p).unwrap();
        let mut r = Cursor::new(&p);
        assert_eq!(OriginalFrameTransfer::read(&mut r).unwrap(), ack);
        r.finish().unwrap();
    }
}
