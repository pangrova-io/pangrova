// SPDX-License-Identifier: Apache-2.0
//! The observer's schema scan and the builder's prepare have different operation IDs.
//! Both are irrevocably tied to one qualification and one original signed SQL.
use super::super::{schema, ImmutableObjectRef, Issuance, WorkerExecutionIdentity};
use super::{
    claim_key, digest, framed, hash, read_frame, require_hash, Capture, CodecError, Cursor, Hash,
    Intent, Original, RootActorRole,
};
use crate::{source::ordinary::OrdinaryRoot, storage::PersistedLogId};

const SCAN: usize = 16 * 1024;
const RESULT: usize = 64 * 1024;
const PREPARE: usize = 12 * 1024;
fn put(p: &mut Vec<u8>, raw: &[u8], max: usize) -> Result<(), CodecError> {
    if raw.is_empty() || raw.len() > max {
        return Err(CodecError::Bounds);
    }
    p.extend((raw.len() as u32).to_be_bytes());
    p.extend(raw);
    Ok(())
}
fn read(c: &mut Cursor<'_>, max: usize) -> Result<Vec<u8>, CodecError> {
    let n = c.u32()? as usize;
    if n == 0 || n > max {
        return Err(CodecError::Bounds);
    }
    Ok(c.take(n)?.to_vec())
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Reference {
    revision: u64,
    digest: Hash,
}
impl Reference {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.revision == 0 {
            return Err(CodecError::Bounds);
        }
        require_hash(&self.digest)?;
        p.extend(self.revision.to_be_bytes());
        p.extend(self.digest);
        Ok(())
    }
    fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            revision: c.u64()?,
            digest: hash(c)?,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Output {
    Prepared(Vec<u8>),
    Start {
        ordinal: u32,
        slot: [u8; 16],
        request: Vec<u8>,
    },
    Ack {
        ordinal: u32,
        slot: [u8; 16],
        started: Reference,
        receipt: Vec<u8>,
        result: Vec<u8>,
    },
    Observe(Vec<u8>),
    Observed(Vec<u8>),
    Publish,
    Retire {
        request: Vec<u8>,
        result: Vec<u8>,
    },
}
mod outputs;
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Command {
    Output {
        source: Capture,
        parent: Reference,
        value: Output,
    },
    Qualify(Intent),
    Scan {
        source: Capture,
        original: Reference,
        request: Vec<u8>,
    },
    Issue {
        source: Capture,
        original: Reference,
        target: Hash,
        scan: Reference,
        observed: Vec<u8>,
        prepare: Vec<u8>,
    },
}
impl Command {
    pub fn dispatches(&self) -> bool {
        matches!(
            self,
            Self::Scan { .. }
                | Self::Issue { .. }
                | Self::Output {
                    value: Output::Start { .. } | Output::Observe(_) | Output::Publish,
                    ..
                }
        )
    }
    pub fn source(&self) -> &Capture {
        match self {
            Self::Qualify(i) => &i.source,
            Self::Scan { source, .. }
            | Self::Issue { source, .. }
            | Self::Output { source, .. } => source,
        }
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        claim_key(self.source(), g)
    }
    pub fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        let d = &self.source().owner;
        (
            RootActorRole::Coordinator,
            d.coordinator_certificate_sha256,
            Some(d.coordinator_enrollment_revision),
        )
    }
    pub fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.encode(p, true)
    }
    fn encode(&self, p: &mut Vec<u8>, include_capture: bool) -> Result<(), CodecError> {
        let (kind, reference) = match self {
            Self::Qualify(i) => return i.append(p),
            Self::Scan { original, .. } => (4, original),
            Self::Issue { original, .. } => (2, original),
            Self::Output { parent, value, .. } => (value.tag(), parent),
        };
        p.push(kind);
        let raw = self.source().canonical()?;
        if raw.len() > 2048 {
            return Err(CodecError::Bounds);
        }
        if include_capture {
            framed(p, &raw)?;
        }
        reference.append(p)?;
        match self {
            Self::Scan { request, .. } => put(p, request, SCAN),
            Self::Issue {
                target,
                scan,
                observed,
                prepare,
                ..
            } => {
                require_hash(target)?;
                p.extend(target);
                scan.append(p)?;
                put(p, observed, RESULT)?;
                put(p, prepare, PREPARE)
            }
            Self::Output { value, .. } => value.append(p),
            Self::Qualify(_) => Err(CodecError::Kind),
        }
    }
    pub(crate) fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        if c.rest.first() == Some(&1) {
            return Ok(Self::Qualify(Intent::read(c)?));
        }
        let tag = c.u8()?;
        let source = Capture::decode(&read_frame(c, 2048)?)?;
        Self::decode(c, tag, source)
    }
    fn decode(c: &mut Cursor<'_>, tag: u8, source: Capture) -> Result<Self, CodecError> {
        let original = Reference::read(c)?;
        match tag {
            4 => Ok(Self::Scan {
                source,
                original,
                request: read(c, SCAN)?,
            }),
            2 => Ok(Self::Issue {
                source,
                original,
                target: hash(c)?,
                scan: Reference::read(c)?,
                observed: read(c, RESULT)?,
                prepare: read(c, PREPARE)?,
            }),
            _ => Ok(Self::Output {
                source,
                parent: original,
                value: Output::read(tag, c)?,
            }),
        }
    }
    pub fn digest(&self) -> Result<Hash, CodecError> {
        let mut p = match self {
            Self::Qualify(i) => return i.digest(),
            Self::Output { value, .. } => value.domain(false),
            Self::Scan { .. } => b"PANGROVA-META-LANCE-OSS-BTREE-SCHEMA-V1\0".to_vec(),
            Self::Issue { .. } => b"PANGROVA-META-LANCE-OSS-BTREE-ISSUE-V1\0".to_vec(),
        };
        self.append(&mut p)?;
        Ok(digest(&p))
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = match self {
            Self::Qualify(i) => return i.operation_id(),
            Self::Output { value, .. } => value.domain(true),
            Self::Scan { .. } => b"PANGROVA-META-LANCE-OSS-BTREE-SCHEMA-ORIGINAL-V1\0".to_vec(),
            Self::Issue { .. } => b"PANGROVA-META-LANCE-OSS-BTREE-ISSUE-ORIGINAL-V1\0".to_vec(),
        };
        self.source().owner.append(&mut p)?;
        p.extend(self.source().acceptance);
        if let Self::Output { value, .. } = self {
            if let Some(n) = value.ordinal() {
                p.extend(n.to_be_bytes());
            }
        }
        Ok(digest(&p).to_vec())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Issued {
    at: PersistedLogId,
    epoch: u64,
    deadline_ms: u64,
    command: Command,
}
impl Issued {
    fn append(&self, p: &mut Vec<u8>, include_capture: bool) -> Result<(), CodecError> {
        self.at.append_payload(p);
        p.extend(self.epoch.to_be_bytes());
        p.extend(self.deadline_ms.to_be_bytes());
        self.command.encode(p, include_capture)
    }
    fn reference(&self) -> Result<Reference, CodecError> {
        let mut p = b"PANGROVA-META-LANCE-OSS-BTREE-ISSUED-V1\0".to_vec();
        self.append(&mut p, true)?;
        Ok(Reference {
            revision: self.at.index,
            digest: digest(&p),
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Ledger {
    pub original: Original,
    steps: Vec<Issued>,
}
impl Ledger {
    pub fn new(original: Original) -> Self {
        Self {
            original,
            steps: vec![],
        }
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        self.original.key(g)
    }
    pub fn latest(&self) -> PersistedLogId {
        self.steps.last().map_or(self.original.at, |x| x.at)
    }
    pub fn next(&self, c: &Command) -> bool {
        match c {
            Command::Scan { .. } => self.steps.is_empty(),
            Command::Issue { .. } => self.steps.len() == 1,
            Command::Output { value, .. } => self.output_next(value),
            _ => false,
        }
    }
    pub fn contains(&self, c: &Command) -> bool {
        match c {
            Command::Qualify(i) => i == &self.original.intent,
            _ => self.steps.iter().any(|step| &step.command == c),
        }
    }
    fn extend(&mut self, step: Issued) -> Result<Hash, CodecError> {
        let previous = self.latest();
        if !self.next(&step.command)
            || step.command.source() != &self.original.intent.source
            || !previous.at_or_before(step.at)
            || previous.index >= step.at.index
            || step.epoch == 0
            || step.deadline_ms == 0
        {
            return Err(CodecError::Inconsistent);
        }
        let reference = match &step.command {
            Command::Scan { original, .. } => original,
            Command::Issue { original, scan, .. } => {
                let first = self.steps.first().ok_or(CodecError::Inconsistent)?;
                if first.reference()? != *scan
                    || first.epoch != step.epoch
                    || first.deadline_ms != step.deadline_ms
                {
                    return Err(CodecError::Inconsistent);
                }
                original
            }
            Command::Output { parent, value, .. } => {
                let first = self.steps.first().ok_or(CodecError::Inconsistent)?;
                let last = self.steps.last().ok_or(CodecError::Inconsistent)?;
                let previous = if value.ordinal().is_some() {
                    self.steps.get(2).ok_or(CodecError::Inconsistent)?
                } else {
                    last
                };
                if first.epoch != step.epoch
                    || first.deadline_ms != step.deadline_ms
                    || previous.reference()? != *parent
                {
                    return Err(CodecError::Inconsistent);
                }
                if let Output::Ack { started, .. } = value {
                    if last.reference()? != *started {
                        return Err(CodecError::Inconsistent);
                    }
                }
                let proof = step.reference()?.digest;
                self.steps.push(step);
                return Ok(proof);
            }
            Command::Qualify(_) => return Err(CodecError::Kind),
        };
        if reference.revision != self.original.at.index
            || reference.digest != self.original.digest()?
        {
            return Err(CodecError::Inconsistent);
        }
        let proof = step.reference()?.digest;
        self.steps.push(step);
        Ok(proof)
    }
    pub fn issue(
        &mut self,
        command: &Command,
        at: PersistedLogId,
        epoch: u64,
        deadline_ms: u64,
    ) -> Result<Hash, CodecError> {
        self.extend(Issued {
            at,
            epoch,
            deadline_ms,
            command: command.clone(),
        })
    }
    pub fn epoch(&self) -> Option<u64> {
        self.steps.first().map(|s| s.epoch)
    }
    pub fn deadline_ms(&self) -> Option<u64> {
        self.steps.first().map(|s| s.deadline_ms)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        let start = p.len();
        self.original.append(p)?;
        if p.len() - start >= crate::source::publication::MAX_SOURCE_CELL_BYTES {
            return Err(CodecError::Bounds);
        }
        for step in &self.steps {
            step.append(p, false)?;
        }
        Ok(())
    }
    pub(crate) fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let mut row = Self::new(Original::read(c)?);
        while !c.rest.is_empty() {
            if row.steps.len() >= 27 {
                return Err(CodecError::Bounds);
            }
            row.extend(Issued {
                at: PersistedLogId::read_payload(c)?,
                epoch: c.u64()?,
                deadline_ms: c.u64()?,
                command: {
                    let tag = c.u8()?;
                    Command::decode(c, tag, row.original.intent.source.clone())?
                },
            })?;
        }
        Ok(row)
    }
}

/// Reconstructed from the selected immutable publication and its native winning members.
/// The same checks run during commit and snapshot reconstruction.
pub struct SourceCut<'a> {
    pub parent: &'a OrdinaryRoot,
    pub data: &'a [ImmutableObjectRef],
    pub rows: u64,
    pub catalog_fingerprint: Hash,
}
impl Ledger {
    pub fn validate(&self, cut: SourceCut<'_>) -> Option<()> {
        let Some(first) = self.steps.first() else {
            return Some(());
        };
        let Command::Scan {
            source: c, request, ..
        } = &first.command
        else {
            return None;
        };
        if c.version >= 256 {
            return None;
        }
        let s = &c.source;
        let marker = s.source_object_key("data").ok()?;
        let prefix = marker.strip_suffix("data")?;
        let manifest = &cut.parent.manifest;
        let path = manifest.object_key.strip_prefix(prefix)?;
        let scan = schema::Cut {
            original: &self.original,
            manifest,
            path,
            catalog_fingerprint: cut.catalog_fingerprint,
            origin_catalog_revision: s.deployment_revision,
            control_epoch: first.epoch,
            deadline_ms: first.deadline_ms,
            provider_budget: 8 * 1024 * 1024,
            policy_context: "",
        }
        .request(request)?;
        let Some(second) = self.steps.get(1) else {
            return Some(());
        };
        let Command::Issue {
            observed,
            target,
            prepare,
            ..
        } = &second.command
        else {
            return None;
        };
        let fields = schema::observed(&scan, observed)?;
        let mut data = std::collections::BTreeMap::new();
        for item in cut.data {
            let key = item.object_key.strip_prefix(prefix)?;
            if !key.starts_with("data/") || data.insert(key.to_owned(), item.clone()).is_some() {
                return None;
            }
        }
        let builder = &self.original.builder.fence.identity;
        let identity = WorkerExecutionIdentity {
            admission_domain_id: builder.admission_domain_id.clone(),
            incarnation_id: builder.incarnation_id.clone(),
        };
        let issue = Issuance {
            source: s,
            catalog_fingerprint: cut.catalog_fingerprint,
            owner: &c.owner,
            principal: &c.actor.principal,
            field_id: fields.id,
            index_name: &c.index,
            version: c.version,
            rows: cut.rows,
            schema: self.original.schema,
            fingerprint: c.fingerprint,
            complete_members: self.original.membership,
            base_revision: c.version.checked_add(1)?,
            origin_catalog_revision: s.deployment_revision,
            before_payload: cut.parent.payload_sha256,
            target_payload: *target,
            source_bytes: 8 * 1024 * 1024,
            index_bytes: 8 * 1024 * 1024,
            max_members: 8,
            metadata_bytes: 320 * 1024,
            manifest_path: path,
            manifest,
            data: &data,
            builder: &builder.worker_id,
            builder_identity: &identity,
            epoch: first.epoch,
            absolute_deadline_ms: first.deadline_ms,
        };
        let build = issue.prepare(prepare)?;
        if build.security != scan.original().security
            || build.accepted_source != scan.original().accepted_snapshot
        {
            return None;
        }
        self.outputs(&issue, prepare, &build)
    }
}
