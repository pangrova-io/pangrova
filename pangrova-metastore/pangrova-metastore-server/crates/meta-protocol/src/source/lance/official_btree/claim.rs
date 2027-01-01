// SPDX-License-Identifier: Apache-2.0
//! Before any external effect: the original CREATE selects its positive DATA parent,
//! independently qualified processes, and complete immutable roster. This is not a
//! lease to write objects or permission to publish a new source head.
mod issuance;
use super::{digest, input::Capture, Hash};
use crate::{
    command::{framed, read_frame},
    root::directory::{RootActorRole, SECURITY_SOURCE_PUBLICATION_SCOPE},
    source::{
        qualification::{scalar_btree::Role, SignedOriginalReleaseRole},
        session::{hash, require_hash},
        stage::StageWorker,
    },
    state::generation_prefix,
    storage::{CodecError, Cursor},
};
pub use issuance::{Command, Ledger, SourceCut};
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Named {
    pub worker: String,
    pub report: SignedOriginalReleaseRole,
}
impl Named {
    fn append(&self, r: Role, out: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.worker.is_empty()
            || self.worker.len() > 128
            || self.worker.chars().any(char::is_control)
        {
            return Err(CodecError::Bounds);
        }
        framed(out, self.worker.as_bytes())?;
        r.append_proof(&self.worker, &self.report, out)
    }
    fn read(r: Role, c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let worker = String::from_utf8(read_frame(c, 128)?).map_err(|_| CodecError::Utf8)?;
        let report = r.read_proof(&worker, c)?;
        Ok(Self { worker, report })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Intent {
    pub source: Capture,
    pub builder: Named,
    pub observer: Named,
}
impl Intent {
    pub fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.builder.worker == self.observer.worker
            || self.builder.report.signer_key != self.observer.report.signer_key
        {
            return Err(CodecError::Inconsistent);
        }
        p.push(1);
        framed(p, &self.source.canonical()?)?;
        self.builder.append(Role::Build, p)?;
        self.observer.append(Role::IndependentObserve, p)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let v = Self {
            source: Capture::decode(&read_frame(r, 16 * 1024)?)?,
            builder: Named::read(Role::Build, r)?,
            observer: Named::read(Role::IndependentObserve, r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn digest(&self) -> Result<Hash, CodecError> {
        let mut b = b"PANGROVA-META-LANCE-OSS-BTREE-QUALIFIED-CLAIM-V1\0".to_vec();
        self.append(&mut b)?;
        Ok(digest(&b))
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut b = b"PANGROVA-META-LANCE-OSS-BTREE-QUALIFY-ORIGINAL-V1\0".to_vec();
        self.source.owner.append(&mut b)?;
        b.extend(self.source.acceptance);
        Ok(digest(&b).to_vec())
    }
    pub fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        let d = &self.source.owner;
        (
            RootActorRole::Coordinator,
            d.coordinator_certificate_sha256,
            Some(d.coordinator_enrollment_revision),
        )
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        claim_key(&self.source, g)
    }
}
fn claim_key(source: &Capture, g: u64) -> Result<Vec<u8>, CodecError> {
    Ledger::lookup_key(g, source.source.table_uuid()?, &source.owner.execution_id)
}
impl Ledger {
    pub fn lookup_key(g: u64, table: [u8; 16], execution: &str) -> Result<Vec<u8>, CodecError> {
        let mut b = generation_prefix(g)?;
        b.extend([crate::source::lance::retention::TAG, 12]);
        framed(&mut b, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        b.extend(table);
        framed(&mut b, execution.as_bytes())?;
        Ok(b)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Original {
    pub at: crate::storage::PersistedLogId,
    pub intent: Intent,
    pub builder: StageWorker,
    pub observer: StageWorker,
    pub manifest: Hash,
    pub membership: Hash,
    pub count: u32,
    pub schema: Hash,
}
impl Original {
    pub fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.intent.append(p)?;
        if self.at.index == 0 {
            return Err(CodecError::Bounds);
        }
        self.at.append_payload(p);
        self.builder.append(p)?;
        self.observer.append(p)?;
        let a = &self.builder.fence.identity;
        let b = &self.observer.fence.identity;
        if self.builder.certificate_sha256 == self.observer.certificate_sha256
            || a.worker_id != self.intent.builder.worker
            || b.worker_id != self.intent.observer.worker
            || (a.admission_domain_id == b.admission_domain_id
                && a.incarnation_id == b.incarnation_id)
            || self.count == 0
            || self.count as usize > super::MAX_MEMBERS
        {
            return Err(CodecError::Inconsistent);
        }
        for h in [self.manifest, self.membership, self.schema] {
            require_hash(&h)?;
            p.extend(h);
        }
        p.extend(self.count.to_be_bytes());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            intent: Intent::read(r)?,
            at: crate::storage::PersistedLogId::read_payload(r)?,
            builder: StageWorker::read(r)?,
            observer: StageWorker::read(r)?,
            manifest: hash(r)?,
            membership: hash(r)?,
            schema: hash(r)?,
            count: r.u32()?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn digest(&self) -> Result<Hash, CodecError> {
        let mut b = b"PANGROVA-META-LANCE-OSS-BTREE-QUALIFIED-ORIGINAL-V1\0".to_vec();
        self.append(&mut b)?;
        Ok(digest(&b))
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        self.intent.key(g)
    }
}
