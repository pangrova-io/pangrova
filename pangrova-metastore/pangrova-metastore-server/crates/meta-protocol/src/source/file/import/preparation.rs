// SPDX-License-Identifier: Apache-2.0
//! Stage preparation is a private HTTP operation, not a SQL TaskRequest.
//! Keep the original seal and route for drain without storing a bearer.
use super::*;
use crate::worker::{StageMode, WorkerIdentity, WorkerRegistration};
use meta_capability::original_v2::pangrova::protocol::v2::{
    CapabilityInventory, Checksum, SecurityContext, SourcePreparationRequest, StageResourceGrant,
    TaskAdmissionSealRequest,
};
use prost::Message;
pub const PREPARATION_TAG: u8 = 87;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Preparation {
    pub import_id: [u8; 16],
    pub task: String,
    pub identity: WorkerIdentity,
    pub coordinator: String,
    pub incarnation: String,
    pub fence: u64,
    pub epoch: u64,
    pub deadline: u64,
    pub cleanup: bool,
    ordinal: usize,
    host: String,
    port: u16,
    tls_port: u16,
    seal: TaskAdmissionSealRequest,
    original: Vec<u8>,
}

fn bad() -> CodecError {
    CodecError::Inconsistent
}

pub fn preparation_key(g: u64, id: &[u8; 16], task: &str) -> Result<Vec<u8>, CodecError> {
    if *id == [0; 16]
        || !task
            .strip_prefix("stage-source-")
            .is_some_and(crate::command::canonical_uuid)
    {
        return Err(CodecError::Bounds);
    }
    let mut p = generation_prefix(g)?;
    p.extend([PREPARATION_TAG, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    p.extend(id);
    framed(&mut p, task.as_bytes())?;
    Ok(p)
}

impl Preparation {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        preparation_key(g, &self.import_id, &self.task)
    }
    pub fn bytes(&self) -> &[u8] {
        &self.original
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if Self::decode(self.original.clone())? != *self {
            return Err(bad());
        }
        framed(p, &self.original)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Self::decode(read_frame(r, 8192)?)
    }
    fn decode(original: Vec<u8>) -> Result<Self, CodecError> {
        let mut r = Cursor::new(&original);
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let import_id = id(&mut r)?;
        let ordinal = usize::from(r.u16()?);
        let cleanup = flag(&mut r)?;
        let _event = id(&mut r)?;
        let timestamp = positive(&mut r)?;
        let worker_id = text(&mut r, 512)?;
        let host = text(&mut r, 1024)?;
        let port = r.u16()?;
        let tls_port = r.u16()?;
        let raw = read_frame(&mut r, 6144)?;
        r.finish()?;
        let seal = TaskAdmissionSealRequest::decode(raw.as_slice()).map_err(|_| bad())?;
        let attempt = seal.attempt.as_ref().ok_or_else(bad)?;
        let owner = attempt.execution_owner.as_ref().ok_or_else(bad)?;
        let worker = attempt.worker_execution_identity.as_ref().ok_or_else(bad)?;
        let identity = WorkerIdentity {
            worker_id,
            admission_domain_id: worker.admission_domain_id.clone(),
            incarnation_id: worker.incarnation_id.clone(),
        };
        identity.validate()?;
        let task = attempt.task_id.clone();
        preparation_key(1, &import_id, &task)?;
        let deadline = seal.deadline_epoch_ms;
        if seal.encode_to_vec() != raw
            || port == 0
            || tls_port == 0
            || timestamp >= deadline
            || deadline > i64::MAX as u64
            || deadline - timestamp > 600_000
            || attempt.query_or_job_id != execution(&import_id)
            || attempt.stage_id != 0
            || attempt.partition_id != 0
            || attempt.attempt_id != 0
            || attempt.plan_epoch != 1
            || attempt.fencing_token != (1u64 << 32) | 1
            || attempt.control_epoch == 0
            || owner.fencing_token == 0
            || owner.fencing_token > i64::MAX as u64
            || seal.protocol.is_none()
            || seal.canonical_request_checksum.is_none()
        {
            return Err(bad());
        }
        Ok(Self {
            import_id,
            task,
            ordinal,
            cleanup,
            identity,
            host,
            port,
            tls_port,
            coordinator: owner.owner_id.clone(),
            incarnation: owner.owner_incarnation.clone(),
            fence: owner.fencing_token,
            epoch: attempt.control_epoch,
            deadline,
            seal,
            original,
        })
    }
    /// Descriptor identity gates a *new* dispatch only. Recovery verifies the
    /// original command against the retained protocol, even after an upgrade.
    pub fn eligible(&self, o: &Submission, worker: &WorkerRegistration, size: u64) -> bool {
        let Some(stage) = worker.stage.as_ref() else {
            return false;
        };
        let Some(p) = self.seal.protocol.as_ref() else {
            return false;
        };
        let Some(path) = o.paths.get(self.ordinal) else {
            return false;
        };
        p.major == 2
            && p.minor == 0
            && p.rollout_epoch == "ai-native-function-resource-r3"
            && p.descriptor_set_sha256.len() == 32
            && CapabilityInventory::decode(worker.capability_inventory.as_slice())
                .is_ok_and(|inventory| inventory.protocol.as_ref() == Some(p))
            && self.identity == worker.identity
            && self.host == worker.host
            && self.port == worker.http_port
            && worker.copy_tls_port == self.tls_port
            && o.backend == stage.backend_scope
            && stage.mode
                == if o.exact {
                    StageMode::ExactVersioned
                } else {
                    StageMode::GovernedContent
                }
            && (self.cleanup
                || (size <= stage.max_source_bytes as u64
                    && stage
                        .allowed_mime_types
                        .iter()
                        .any(|m| m == mime(&path.name))))
    }
    pub fn require_manifest(&self, job: &Job) -> Result<u64, CodecError> {
        let o = &job.original;
        let at = job.progress.sealed.ok_or_else(bad)?;
        if self.import_id != o.import_id
            || self.cleanup && o.exact
            || job.progress.discovered.len() != o.paths.len()
        {
            return Err(bad());
        }
        let mode = if o.exact {
            "EXACT_VERSIONED"
        } else {
            "GOVERNED_CONTENT"
        };
        let size = job
            .progress
            .discovered
            .get(self.ordinal)
            .ok_or_else(bad)?
            .size;
        let (manifest, source) = manifest(job, at, mode, self.ordinal)?;
        let scope = [
            "pangrova-stage-import-v2",
            &o.table.tenant,
            &o.principal,
            &id_text(&o.import_id),
            &manifest,
            &source,
            &execution(&self.import_id),
            &self.task,
            &self.identity.worker_id,
            &self.identity.admission_domain_id,
            &self.identity.incarnation_id,
            &self.coordinator,
            &self.incarnation,
            &self.fence.to_string(),
            &self.epoch.to_string(),
            &self.deadline.to_string(),
            mode,
            &self.cleanup.to_string(),
        ]
        .join("\0");
        let bytes = if self.cleanup { 0 } else { size };
        let parts = if bytes < 8_388_608 {
            0
        } else {
            bytes.div_ceil(8_388_608).min(10_000)
        };
        let digest = |b: &[u8]| {
            Some(Checksum {
                algorithm: 1,
                digest: Sha256::digest(b).to_vec(),
            })
        };
        let request = SourcePreparationRequest {
            protocol: self.seal.protocol.clone(),
            attempt: self.seal.attempt.clone(),
            security: Some(SecurityContext {
                tenant_id: o.table.tenant.clone(),
                principal: o.principal.clone(),
                ..Default::default()
            }),
            resource_grant: Some(StageResourceGrant {
                grant_id: format!("{}:prepare", self.task),
                cpu_slots: 1,
                jvm_heap_bytes: 1_048_576 + parts * 4096,
                spill_bytes: bytes,
                object_store_write_bytes: bytes,
                object_store_read_bytes: bytes
                    .checked_mul(2)
                    .filter(|v| *v <= i64::MAX as u64)
                    .ok_or_else(bad)?,
                ..Default::default()
            }),
            deadline_epoch_ms: self.deadline,
            trace_context: None,
            source_command_sha256: digest(scope.as_bytes()),
        };
        if digest(&request.encode_to_vec()) != self.seal.canonical_request_checksum {
            return Err(bad());
        }
        Ok(size)
    }
}

fn mime(path: &str) -> &'static str {
    match path
        .rsplit_once('.')
        .map(|(_, s)| s.to_ascii_lowercase())
        .as_deref()
    {
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("png") => "image/png",
        Some("webp") => "image/webp",
        Some("pdf") => "application/pdf",
        Some("txt" | "md") => "text/plain",
        Some("csv") => "text/csv",
        Some("json") => "application/json",
        Some("mp3") => "audio/mpeg",
        Some("wav") => "audio/wav",
        Some("mp4") => "video/mp4",
        _ => "application/octet-stream",
    }
}

fn manifest(
    job: &Job,
    at: InstantValue,
    mode: &str,
    ordinal: usize,
) -> Result<(String, String), CodecError> {
    fn put(h: &mut Sha256, s: &str) {
        h.update((s.len() as u32).to_be_bytes());
        h.update(s.as_bytes());
    }
    let o = &job.original;
    let mut h = Sha256::new();
    h.update(2u32.to_be_bytes());
    for s in [
        &id_text(&o.import_id),
        &o.table.tenant,
        &o.principal,
        &execution(&o.import_id),
        &id_text(&o.stage),
        &utc(o.stage_revision),
        &o.profile,
        &id_text(&o.profile_incarnation),
    ] {
        put(&mut h, s)
    }
    h.update(o.profile_revision.to_be_bytes());
    for s in [
        &id_text(&o.table_id),
        &encode_lower(&o.backend),
        mode,
        &utc(at),
    ] {
        put(&mut h, s)
    }
    h.update((o.paths.len() as u32).to_be_bytes());
    let mut selected = String::new();
    for (index, (path, head)) in o.paths.iter().zip(&job.progress.discovered).enumerate() {
        let mut item = Sha256::new();
        for s in [
            &path.name,
            head.version.as_ref().ok_or_else(bad)?,
            &head.etag,
        ] {
            put(&mut item, s)
        }
        item.update(head.size.to_be_bytes());
        let value = encode_lower(&item.finalize());
        put(&mut h, &value);
        if index == ordinal {
            selected = value;
        }
    }
    Ok((encode_lower(&h.finalize()), selected))
}

// java.time.Instant emits 0, 3, 6 or 9 fractional digits. Start the
// Gregorian cycle in March so the leap day ends the year.
fn utc(t: InstantValue) -> String {
    let days = t.epoch_second.div_euclid(86_400) + 719_468;
    let in_era = days.rem_euclid(146_097);
    let y = (in_era - in_era / 1460 + in_era / 36524 - in_era / 146096) / 365;
    let doy = in_era - (365 * y + y / 4 - y / 100);
    let m = (5 * doy + 2) / 153;
    let day = doy - (153 * m + 2) / 5 + 1;
    let month = if m < 10 { m + 3 } else { m - 9 };
    let year = days.div_euclid(146_097) * 400 + y + i64::from(month <= 2);
    let year = if (0..10000).contains(&year) {
        format!("{year:04}")
    } else {
        format!("{year:+05}")
    };
    let s = t.epoch_second.rem_euclid(86_400);
    let mut fraction = format!(".{:09}", t.nano);
    while fraction.ends_with("000") {
        fraction.truncate(fraction.len() - 3);
    }
    if fraction == "." {
        fraction.clear()
    }
    format!(
        "{year}-{month:02}-{day:02}T{:02}:{:02}:{:02}{fraction}Z",
        s / 3600,
        s % 3600 / 60,
        s % 60
    )
}
