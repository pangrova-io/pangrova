// SPDX-License-Identifier: Apache-2.0
//! A committed generated-column append is not an accepted BUILD statement.
//! Its original proposal, declaration and target select one existing generation idempotency slot.
use super::*;
use crate::{
    coordinator::{append_fence, read_fence, CoordinatorFence},
    managed::iceberg::{
        GeneratedColumns, GeneratedWork, ManagedIcebergCatalogAction, ManagedIcebergCatalogIntent,
    },
    root::directory::EXECUTION_OWNER_SCOPE,
    source::publication::hex,
    state::execution_owner_scope,
};
use meta_capability::original_v2::pangrova::protocol::v2::{ExecutionMode, GeneratedColumnSet};
use prost::Message;

pub const PREFIX: &str = "generated-append-v17:";
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Principal {
    pub certificate: Hash,
    pub enrollment: u64,
    pub holder: CoordinatorFence,
    pub term: i64,
    pub revision: u64,
}

impl Principal {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.certificate == [0; 32]
            || self.term <= 0
            || [self.enrollment, self.revision]
                .iter()
                .any(|k| !(1..=i64::MAX as u64).contains(k))
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.certificate);
        p.extend(self.enrollment.to_be_bytes());
        append_fence(&self.holder, p)?;
        p.extend(self.term.to_be_bytes());
        p.extend(self.revision.to_be_bytes());
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            certificate: digest(r)?,
            enrollment: r.u64()?,
            holder: read_fence(r)?,
            term: r.u64()? as i64,
            revision: r.u64()?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Origin {
    pub query: String,
    pub proposal: Hash,
    pub target: String,
}

impl Origin {
    pub fn slot(&self) -> Result<String> {
        if self.query.len() > 128
            || execution_owner_scope(&self.query)? != EXECUTION_OWNER_SCOPE
            || self.proposal == [0; 32]
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = b"PANGROVA-GENERATED-APPEND-TARGET-V17\0".to_vec();
        text(&mut p, &self.query)?;
        p.extend(self.proposal);
        text(&mut p, &self.target)?;
        Ok(format!("{PREFIX}{}", hex(&sha256(&p))))
    }

    pub fn matches(&self, work: &GeneratedWork) -> bool {
        self.query == work.owner.execution_id && self.proposal == work.proposal_sha256
    }
}

/// Validate the unmodified SDK declaration against the committed digest. The
/// declaration order is the roster order; many target columns may share one model.
pub fn roster(bytes: &[u8], head: &GeneratedColumns) -> Result<Vec<String>> {
    if bytes.is_empty() || bytes.len() > MAX_BLOB || sha256(bytes) != head.declaration {
        return Err(CodecError::Inconsistent);
    }
    let set = GeneratedColumnSet::decode(bytes).map_err(|_| CodecError::Inconsistent)?;
    if set.encode_to_vec() != bytes
        || set.schema_version != 1
        || set.definitions.is_empty()
        || set.definitions.len() > 256
    {
        return Err(CodecError::Bounds);
    }
    let mut seen = BTreeSet::new();
    let mut models = BTreeSet::new();
    let mut names = Vec::with_capacity(set.definitions.len());
    for item in set.definitions {
        if item.execution_mode != ExecutionMode::Async as i32
            || item.source_columns.is_empty()
            || item.target_column.trim().is_empty()
            || item.target_column.len() > 1024
            || item.target_column.chars().any(char::is_control)
            || !seen.insert(item.target_column.to_lowercase())
        {
            return Err(CodecError::Inconsistent);
        }
        models.insert(item.logical_model_name);
        names.push(item.target_column);
    }
    if models != head.models.iter().map(|m| m.name.clone()).collect() {
        return Err(CodecError::Inconsistent);
    }
    Ok(names)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Build {
    pub principal: Principal,
    pub origin: Origin,
    pub definitions: Vec<u8>,
    pub submission: Submission,
}

impl Build {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.submission.execution_kind != "BUILD"
            || self.submission.artifact_type != "GENERATED_COLUMN_VALUES"
            || self.submission.idempotency != self.origin.slot()?
            || self.submission.pages.is_empty()
            || self.submission.initial_pages().len() != self.submission.pages.len()
        {
            return Err(CodecError::Inconsistent);
        }
        self.principal.append(p)?;
        text(p, &self.origin.query)?;
        p.extend(self.origin.proposal);
        text(p, &self.origin.target)?;
        blob(p, &self.definitions)?;
        self.submission.append(p)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            principal: Principal::read(r)?,
            origin: Origin {
                query: string(r)?,
                proposal: digest(r)?,
                target: string(r)?,
            },
            definitions: data(r)?,
            submission: Submission::read(r)?,
        })
    }

    pub fn matches(
        &self,
        original: &ManagedIcebergCatalogIntent,
        work: &GeneratedWork,
    ) -> Result<bool> {
        let ManagedIcebergCatalogAction::CommitTable {
            namespace,
            table,
            permit: Some(permit),
            ..
        } = &original.action
        else {
            return Ok(false);
        };
        let Some(append) = &permit.generated else {
            return Ok(false);
        };
        let source = format!("{}.{namespace}.{table}", original.catalog);
        let artifact = format!(
            "generated-values-{}",
            hex(&sha256(
                format!("{source}\0{}", self.origin.target.to_lowercase()).as_bytes()
            ))
        );
        Ok(self.origin.matches(work)
            && work.tenant == self.submission.tenant
            && self.submission.principal == original.principal
            && self.submission.artifact == artifact
            && self.submission.permissions.iter().all(|p| {
                p.catalog == original.catalog && p.schema == *namespace && p.table == *table
            })
            && self
                .submission
                .permissions
                .iter()
                .any(|p| p.privilege == "SELECT")
            && roster(&self.definitions, &append.head)?.contains(&self.origin.target))
    }
}

/// The source hold belongs to this exact generation and native table revision.
/// Phase 1 is a durable intention only; no Worker may acquire until phase 2.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Pin {
    pub phase: u8,
    pub origin: Origin,
    pub table: [u8; 16],
    pub snapshot: u64,
    pub metadata: Hash,
    pub owner: Hash,
}

impl Pin {
    pub fn key(g: u64, tenant: &str, job: &str) -> Result<Vec<u8>> {
        let mut p = prefix(g, 13)?;
        text(&mut p, tenant)?;
        text(&mut p, job)?;
        Ok(p)
    }
    pub fn for_build(
        build: &Build,
        original: &ManagedIcebergCatalogIntent,
        work: &GeneratedWork,
    ) -> Result<Self> {
        let ManagedIcebergCatalogAction::CommitTable {
            permit: Some(p), ..
        } = &original.action
        else {
            return Err(CodecError::Inconsistent);
        };
        let head = &p.generated.as_ref().ok_or(CodecError::Inconsistent)?.head;
        let (snapshot, _) = head.snapshot.ok_or(CodecError::Inconsistent)?;
        let mut bytes = vec![];
        for field in [
            "generated-value-generation-v1",
            &build.submission.tenant,
            &build.submission.artifact,
            &build.submission.generation,
        ] {
            blob(&mut bytes, field.as_bytes())?;
        }
        Ok(Self {
            phase: 1,
            origin: build.origin.clone(),
            table: work.table_uuid,
            snapshot,
            metadata: head.metadata.content_sha256,
            owner: sha256(&bytes),
        })
    }
    pub fn canonical(&self) -> Result<Vec<u8>> {
        if !(1..=4).contains(&self.phase)
            || self.snapshot == 0
            || self.table == [0; 16]
            || self.metadata == [0; 32]
            || self.owner == [0; 32]
        {
            return Err(CodecError::Bounds);
        }
        self.origin.slot()?;
        let mut p = vec![1, self.phase];
        text(&mut p, &self.origin.query)?;
        p.extend(self.origin.proposal);
        text(&mut p, &self.origin.target)?;
        p.extend(self.table);
        p.extend(self.snapshot.to_be_bytes());
        p.extend(self.metadata);
        p.extend(self.owner);
        Ok(p)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let v = Self {
            phase: r.u8()?,
            origin: Origin {
                query: string(r)?,
                proposal: digest(r)?,
                target: string(r)?,
            },
            table: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            snapshot: r.u64()?,
            metadata: digest(r)?,
            owner: digest(r)?,
        };
        v.canonical()?;
        Ok(v)
    }
}

/// A process cannot certify another source or move a hold without the exact previous row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Advance {
    pub principal: Principal,
    pub tenant: String,
    pub job: String,
    pub binding: Hash,
    pub previous: Pin,
    pub revision: u64,
}
impl Advance {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.binding == [0; 32] || self.revision == 0 || self.previous.phase == 4 {
            return Err(CodecError::Bounds);
        }
        self.principal.append(p)?;
        text(p, &self.tenant)?;
        text(p, &self.job)?;
        p.extend(self.binding);
        p.extend(self.previous.canonical()?);
        p.extend(self.revision.to_be_bytes());
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            principal: Principal::read(r)?,
            tenant: string(r)?,
            job: string(r)?,
            binding: digest(r)?,
            previous: Pin::read(r)?,
            revision: r.u64()?,
        })
    }
}

/// Compact source manifest entries are references to verified Native report cohorts, not a copy of their outputs.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Leaf {
    pub target: String,
    pub job: String,
    pub submission: Hash,
    pub manifest: Hash,
    pub reports: Hash,
}

pub fn source_manifest(
    work: &GeneratedWork,
    snapshot: u64,
    metadata: Hash,
    declaration: Hash,
    leaves: &[Leaf],
) -> Result<Vec<u8>> {
    if leaves.is_empty() || leaves.len() > 256 || snapshot == 0 {
        return Err(CodecError::Bounds);
    }
    let mut p = b"PANGROVA-GENERATED-APPEND-MANIFEST-V17\0".to_vec();
    text(&mut p, &work.owner.execution_id)?;
    p.extend(work.proposal_sha256);
    p.extend(work.table_uuid);
    p.extend(work.head_revision.to_be_bytes());
    p.extend(snapshot.to_be_bytes());
    p.extend(metadata);
    p.extend(declaration);
    p.extend((leaves.len() as u16).to_be_bytes());
    let mut jobs = BTreeSet::new();
    for l in leaves {
        if !jobs.insert(&l.job) || [l.submission, l.manifest, l.reports].contains(&[0; 32]) {
            return Err(CodecError::Inconsistent);
        }
        text(&mut p, &l.target)?;
        text(&mut p, &l.job)?;
        p.extend(l.submission);
        p.extend(l.manifest);
        p.extend(l.reports);
    }
    Ok(p)
}

pub fn build_digest(bytes: &[u8]) -> Hash {
    let mut p = b"PANGROVA-GENERATED-NATIVE-BUILD-V17\0".to_vec();
    p.extend(bytes);
    sha256(&p)
}

pub fn slot_key(g: u64, tenant: &str, id: &str) -> Result<Vec<u8>> {
    let mut p = prefix(g, 2)?;
    text(&mut p, tenant)?;
    text(&mut p, id)?;
    Ok(p)
}

/// Exact values/locator siblings must share their physical input, generation and row count.
pub fn verify_report(bytes: &[u8], pin: &Pin, generation: &str, source: &str) -> bool {
    use meta_capability::original_v2::pangrova::protocol::v2::{ArtifactObjectScope, TaskReport};
    let Some(work) = TaskReport::decode(bytes).ok().and_then(|v| v.artifact_work) else {
        return false;
    };
    if pin.phase != 2
        || work.source_id != source
        || work.source_snapshot != pin.snapshot.to_string()
        || work.staging_generation != generation
        || work.outputs.len() != 2
    {
        return false;
    }
    let mut pair = work.outputs;
    pair.sort_by_key(|x| x.ordinal);
    let (values, locators) = (&pair[0], &pair[1]);
    values.ordinal == 0
        && values.object_role == "GENERATED_VALUES"
        && locators.ordinal == 1
        && locators.object_role == "ROW_LOCATORS"
        && !values.source_object_id.trim().is_empty()
        && values.source_object_id == locators.source_object_id
        && values.row_count == locators.row_count
        && values.object_id != locators.object_id
        && values.opaque_uri != locators.opaque_uri
        && pair.iter().all(|o| {
            o.scope == ArtifactObjectScope::SourceObject as i32
                && o.size_bytes > 0
                && !o.object_id.trim().is_empty()
                && o.checksum.as_ref().is_some_and(|c| c.algorithm==meta_capability::original_v2::pangrova::protocol::v2::checksum::Algorithm::Sha256 as i32 && c.digest.len()==32)
                && match o.opaque_uri.split_once("://") {
                    Some((scheme @ ("s3" | "oss"), path))=> {
                        use meta_capability::original_v2::pangrova::protocol::v2::exact_object_revision_ref::Provider;
                        path.split_once('/').is_some_and(|(bucket,key)| !bucket.is_empty()&&!key.is_empty()&&o.exact_revision.as_ref().is_some_and(|r|
                            r.object_key==key && r.scope_sha256.len()==32 && r.scope_sha256.iter().any(|b|*b!=0) &&
                            !r.version_id.trim().is_empty() && r.version_id!="null" && r.size_bytes==Some(o.size_bytes) &&
                            (scheme=="s3" && r.provider==Provider::S3 as i32 && r.version_id==o.s3_version_id ||
                             scheme=="oss" && r.provider==Provider::Oss as i32 && o.s3_version_id.is_empty())))
                    },
                    None | Some(("file",_))=>!o.opaque_uri.trim().is_empty()&&o.exact_revision.is_none()&&o.s3_version_id.is_empty(),
                    _=>false,
                }
        })
}
