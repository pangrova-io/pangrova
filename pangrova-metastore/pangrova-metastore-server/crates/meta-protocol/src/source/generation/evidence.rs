// SPDX-License-Identifier: Apache-2.0
//! One pre-send Worker identity and one immutable Native receipt per leased page.
use super::{lease::Lease, *};
use crate::{command::InstantValue, worker::WorkerEndpoint};
use meta_capability::original_v2::pangrova::protocol::v2::{TaskAttemptId, TaskReport};
use prost::Message;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Issue {
    pub worker: WorkerEndpoint,
    pub attempt: Vec<u8>,
    pub request_sha256: Hash,
    pub seal_sha256: Hash,
    pub deadline_ms: u64,
}

impl Issue {
    pub fn deadline(&self) -> Result<InstantValue> {
        if self.deadline_ms == 0 || self.deadline_ms > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        let t = InstantValue {
            epoch_second: (self.deadline_ms / 1000) as i64,
            nano: (self.deadline_ms % 1000) as u32 * 1_000_000,
        };
        t.validate()?;
        Ok(t)
    }

    pub fn verify(&self, lease: &Lease, page: &Page) -> Result<Hash> {
        let bad = || CodecError::Inconsistent;
        let a = TaskAttemptId::decode(self.attempt.as_slice()).map_err(|_| bad())?;
        let owner = a.execution_owner.as_ref().ok_or_else(bad)?;
        let worker = a.worker_execution_identity.as_ref().ok_or_else(bad)?;
        if self.deadline()? > lease.until
            || self.request_sha256 == [0; 32]
            || self.seal_sha256 == [0; 32]
            || a.encode_to_vec() != self.attempt
            || a.query_or_job_id != lease.owner.execution_id
            || a.stage_id != page.stage as i32
            || a.partition_id != page.partition as i32
            || page.id != lease.id
            || a.task_id.trim().is_empty()
            || a.attempt_id != 0
            || a.plan_epoch != lease.owner.fence as u64
            || a.fencing_token != lease.fence
            || a.control_epoch != lease.epoch
            || owner.owner_id != lease.owner.owner_id
            || owner.owner_incarnation != lease.owner.owner_incarnation
            || owner.fencing_token != lease.owner.fence as u64
            || worker.admission_domain_id.trim().is_empty()
            || worker.incarnation_id.trim().is_empty()
        {
            return Err(bad());
        }
        Ok(crate::source::task::frames::worker_execution_sha256(worker))
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        self.worker.append(p)?;
        self.deadline()?;
        if self.attempt.is_empty()
            || self.attempt.len() > 2048
            || self.request_sha256 == [0; 32]
            || self.seal_sha256 == [0; 32]
        {
            return Err(CodecError::Bounds);
        }
        framed(p, &self.attempt)?;
        p.extend(self.request_sha256);
        p.extend(self.seal_sha256);
        p.extend(self.deadline_ms.to_be_bytes());
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            worker: WorkerEndpoint::read(r)?,
            attempt: read_frame(r, 2048)?,
            request_sha256: digest(r)?,
            seal_sha256: digest(r)?,
            deadline_ms: r.u64()?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Evidence {
    pub position: u16,
    pub acquired: InstantValue,
    pub issued: InstantValue,
    pub issue: Issue,
    pub completed: Option<(InstantValue, Vec<u8>)>,
}

impl Evidence {
    pub fn verify(&self, lease: &Lease, input: &Submission) -> Result<()> {
        let bad = || CodecError::Inconsistent;
        let pages = input.initial_pages();
        let page = pages.get(usize::from(self.position)).ok_or_else(bad)?;
        if self.position != lease.position
            || self.acquired > self.issued
            || self.issued >= self.issue.deadline()?
            || self.issued >= lease.until
        {
            return Err(bad());
        }
        self.issue.verify(lease, page)?;
        if let Some((at, bytes)) = &self.completed {
            let report = TaskReport::decode(bytes.as_slice()).map_err(|_| bad())?;
            let work = report.artifact_work.as_ref().ok_or_else(bad)?;
            if *at < self.issued
                || *at >= lease.until
                || report.state != 4
                || report.report_origin != 1
                || report.execution_drain_state != 1
                || report.error.is_some()
                || work.error.is_some()
                || report.compaction_stage_receipt.is_some()
                || report.cdc_event_time.is_some()
                || report.attempt.as_ref().ok_or_else(bad)?.encode_to_vec() != self.issue.attempt
                || work.job_id != lease.owner.execution_id
                || work.page_id != lease.id
                || work.fencing_token != lease.fence
                || work.staging_generation != input.generation
                || work.source_id.trim().is_empty()
                || work.source_snapshot.trim().is_empty()
                || work.outputs.is_empty()
                || report.encode_to_vec() != *bytes
            {
                return Err(bad());
            }
        }
        Ok(())
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        p.extend(self.position.to_be_bytes());
        self.acquired.validate()?;
        self.acquired.append(p);
        self.issued.validate()?;
        self.issued.append(p);
        self.issue.append(p)?;
        if let Some((at, bytes)) = &self.completed {
            p.push(1);
            at.validate()?;
            at.append(p);
            report_frame(p, bytes)
        } else {
            p.push(0);
            Ok(())
        }
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            position: r.u16()?,
            acquired: InstantValue::read(r)?,
            issued: InstantValue::read(r)?,
            issue: Issue::read(r)?,
            completed: match r.u8()? {
                0 => None,
                1 => Some((InstantValue::read(r)?, read_frame(r, CHUNK)?)),
                _ => return Err(CodecError::Kind),
            },
        })
    }
}
pub(super) fn report_frame(p: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
    if bytes.is_empty() || bytes.len() > CHUNK {
        return Err(CodecError::Bounds);
    }
    framed(p, bytes)
}
pub fn evidence_key(g: u64, tenant: &str, job: &str, position: u16) -> Result<Vec<u8>> {
    let mut p = prefix(g, 9)?;
    text(&mut p, tenant)?;
    text(&mut p, job)?;
    p.extend(position.to_be_bytes());
    Ok(p)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Publication {
    pub manifest: Hash,
    pub reports: Hash,
    pub at: InstantValue,
}
impl Publication {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.manifest == [0; 32] || self.reports == [0; 32] {
            return Err(CodecError::Bounds);
        }
        p.extend(self.manifest);
        p.extend(self.reports);
        self.at.validate()?;
        self.at.append(p);
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            manifest: digest(r)?,
            reports: digest(r)?,
            at: InstantValue::read(r)?,
        })
    }
}
pub fn publication_key(g: u64, tenant: &str, job: &str) -> Result<Vec<u8>> {
    let mut p = prefix(g, 10)?;
    text(&mut p, tenant)?;
    text(&mut p, job)?;
    Ok(p)
}
pub fn verify_reports(
    input: &Submission,
    publication: &Publication,
    mut select: impl FnMut(u16) -> std::io::Result<Option<Evidence>>,
) -> std::io::Result<bool> {
    // This dedicated path checks every actual Native receipt, physical version
    // and the complete independently reproducible index manifest. Never use
    // the ordinary export transcript alone to publish an index.
    if input.execution_kind=="BUILD" && input.artifact_type=="TEXT_INDEX" {
        return crate::source::indexing::native::bm25::verify(input,publication,select);
    }
    if input.execution_kind == "BUILD" && input.artifact_type == "VECTOR_INDEX" {
        return crate::source::indexing::native::vector::verify(input, publication, select);
    }
    // A single-stage native generated-values build has a fixed report per source page,
    // like an export. Other builds and multi-stage graphs have a different publication owner.
    if !matches!(
        (input.execution_kind.as_str(), input.artifact_type.as_str()),
        ("EXPORT", "TABULAR_EXPORT") | ("BUILD", "GENERATED_COLUMN_VALUES")
    ) || input.pages.is_empty()
        || input.initial_pages().len() != input.pages.len()
    {
        return Ok(false);
    }
    let mut transcript = b"PANGROVA-GENERATION-NATIVE-REPORTS-V1\0".to_vec();
    for n in 0..input.pages.len() {
        let Some(v) = select(n as u16)? else {
            return Ok(false);
        };
        let Some((time, bytes)) = v.completed else {
            return Ok(false);
        };
        if v.position as usize != n || time > publication.at {
            return Ok(false);
        }
        transcript.extend(sha256(&bytes));
    }
    Ok(sha256(&transcript) == publication.reports)
}

/// One ordered candidate per export. Distinct completions only, including out-of-order arrivals.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reported {
    pub created: u64,
    pub memory: u64,
    pub total: u16,
    pub positions: BTreeSet<u16>,
    // Older cohorts contain the set only. Never infer completion order from page rank.
    pub last_position: Option<u16>,
}
impl Reported {
    pub fn key(g: u64, b: &Binding, created: u64) -> Result<Vec<u8>> {
        Position {
            tenant: b.tenant.clone(),
            job: b.job.clone(),
            created,
        }
        .key(g, true)
    }
    pub fn ready(&self) -> bool {
        self.positions.len() == usize::from(self.total)
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.created == 0
            || self.memory == 0
            || self.positions.is_empty()
            || usize::from(self.total) > MAX_PAGES
            || self.last_position.is_some_and(|p| !self.positions.contains(&p))
            || self.positions.iter().any(|v| *v >= self.total)
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.created.to_be_bytes());
        p.extend(self.memory.to_be_bytes());
        p.extend(self.total.to_be_bytes());
        p.extend((self.positions.len() as u16).to_be_bytes());
        for n in &self.positions {
            p.extend(n.to_be_bytes());
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let created = r.u64()?;
        let memory = r.u64()?;
        let total = r.u16()?;
        let count = r.u16()?;
        if count > total || usize::from(total) > MAX_PAGES {
            return Err(CodecError::Bounds);
        }
        let mut positions = BTreeSet::new();
        for _ in 0..count {
            let n = r.u16()?;
            if positions.last().is_some_and(|prev| *prev >= n) {
                return Err(CodecError::Inconsistent);
            }
            positions.insert(n);
        }
        Ok(Self {
            created,
            memory,
            total,
            positions,
            last_position: None,
        })
    }
}
