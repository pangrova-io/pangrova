// SPDX-License-Identifier: Apache-2.0
//! A private CREATE receipt stays invisible until a different Worker has reopened
//! both exact v2 objects. The first dispatch and observation are single-use.
use super::{
    slot::{bytes, decode, digest, encode},
    *,
};
use crate::{
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE, source::publication::DdlExecutionOwner,
    state::generation_prefix, worker::WorkerIdentity,
};

pub const TAG: u8 = 89;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Issuer {
    pub worker: WorkerIdentity,
    pub request: Hash,
}

impl Issuer {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.worker.validate()?;
        if self.request == [0; 32] {
            return Err(CodecError::Inconsistent);
        }
        encode(p, &self.worker.worker_id)?;
        encode(p, &self.worker.admission_domain_id)?;
        encode(p, &self.worker.incarnation_id)?;
        p.extend(self.request);
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            worker: WorkerIdentity {
                worker_id: decode(r)?,
                admission_domain_id: decode(r)?,
                incarnation_id: decode(r)?,
            },
            request: bytes(r)?,
        })
    }
}

/// The original successful empty CREATE, never substituted by the current catalog head.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Empty {
    pub source: SourceIdentity,
    pub schema: Hash,
    pub membership: Hash,
    pub manifest: ImmutableObjectRef,
    pub transaction: ImmutableObjectRef,
    pub release: Hash,
    pub preparer: Issuer,
}

impl Empty {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.source.append(p)?;
        if self.schema == [0; 32] || self.release == [0; 32] {
            return Err(CodecError::Inconsistent);
        }
        require_original_pair(
            &self.source,
            &self.manifest,
            &self.membership,
            &self.transaction,
            0,
        )?;
        p.extend(self.schema);
        p.extend(self.membership);
        self.manifest.append(p, MAX_METADATA_BYTES)?;
        self.transaction
            .append(p, MAX_METADATA_BYTES - self.manifest.size_bytes as u64)?;
        p.extend(self.release);
        self.preparer.append(p)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let source = SourceIdentity::read(r)?;
        let schema = bytes(r)?;
        let membership = bytes(r)?;
        let manifest = ImmutableObjectRef::read(r, MAX_METADATA_BYTES)?;
        let transaction =
            ImmutableObjectRef::read(r, MAX_METADATA_BYTES - manifest.size_bytes as u64)?;
        Ok(Self {
            source,
            schema,
            membership,
            manifest,
            transaction,
            release: bytes(r)?,
            preparer: Issuer::read(r)?,
        })
    }
}

/// Every phase repeats the same immutable inputs for operation lookup after a lost reply.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Intent {
    pub owner: DdlExecutionOwner,
    pub acceptance: Hash,
    pub revision: u64,
    pub principal: String,
    pub original: Empty,
    pub action: Action,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Action {
    Prepare,
    Observe(Box<Observation>),
    Adopt(Box<Observation>, String, Hash),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Observation {
    pub observer: Issuer,
    pub prepared: Hash,
    pub membership: Hash,
    pub manifest: ImmutableObjectRef,
    pub transaction: ImmutableObjectRef,
}
impl Observation {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.observer.append(p)?;
        p.extend(self.prepared);
        p.extend(self.membership);
        self.manifest.append(p, MAX_METADATA_BYTES)?;
        self.transaction
            .append(p, MAX_METADATA_BYTES - self.manifest.size_bytes as u64)?;
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Box<Self>, CodecError> {
        let observer = Issuer::read(r)?;
        let prepared = bytes(r)?;
        let membership = bytes(r)?;
        let manifest = ImmutableObjectRef::read(r, MAX_METADATA_BYTES)?;
        let transaction =
            ImmutableObjectRef::read(r, MAX_METADATA_BYTES - manifest.size_bytes as u64)?;
        Ok(Box::new(Self {
            observer,
            prepared,
            membership,
            manifest,
            transaction,
        }))
    }
}
impl Intent {
    fn subject(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        if self.acceptance == [0; 32] || !(1..=i64::MAX as u64).contains(&self.revision) {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.acceptance);
        p.extend(self.revision.to_be_bytes());
        encode(p, &self.principal)?;
        self.original.append(p)
    }
    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-EVENT-CREATE-V17\0".to_vec();
        self.subject(&mut p)?;
        Ok(digest(&p))
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-META-EVENT-STEP-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(digest(&p).to_vec())
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        creation_key(g, &self.original.source)
    }
    pub fn head(&self) -> Result<Option<Head>, CodecError> {
        let observed = match &self.action {
            Action::Prepare => return Ok(None),
            Action::Observe(o) | Action::Adopt(o, _, _) => o,
        };
        let first = &self.original;
        let a = &first.preparer.worker;
        let b = &observed.observer.worker;
        if a.worker_id == b.worker_id
            || a.incarnation_id == b.incarnation_id
            || first.preparer.request == observed.observer.request
            || first.manifest.content_sha256 == observed.manifest.content_sha256
            || first.membership == observed.membership
            || observed.prepared == [0; 32]
            || first.transaction.content_sha256 == observed.transaction.content_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        let Action::Adopt(_, store, _) = &self.action else {
            require_original_pair(
                &first.source,
                &observed.manifest,
                &observed.membership,
                &observed.transaction,
                1,
            )?;
            return Ok(None);
        };
        let head = Head {
            source: first.source.clone(),
            schema: first.schema,
            membership: observed.membership,
            manifest: observed.manifest.clone(),
            transaction: observed.transaction.clone(),
            store_incarnation: store.clone(),
            rows: 0,
            data: None,
        };
        head.append(&mut Vec::new())?;
        Ok(Some(head))
    }
    pub fn advances(&self, old: Option<&Self>) -> bool {
        match (&self.action, old) {
            (Action::Prepare, None) => true,
            (Action::Observe(_), Some(prior)) => {
                matches!(prior.action, Action::Prepare) && self.same(prior)
            }
            (Action::Adopt(next, _, _), Some(prior)) => {
                matches!(&prior.action,Action::Observe(v) if v==next) && self.same(prior)
            }
            _ => false,
        }
    }
    fn same(&self, other: &Self) -> bool {
        self.owner == other.owner
            && self.acceptance == other.acceptance
            && self.revision == other.revision
            && self.principal == other.principal
            && self.original == other.original
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.subject(p)?;
        self.head()?;
        match &self.action {
            Action::Prepare => p.push(1),
            Action::Observe(v) => {
                p.push(2);
                v.append(p)?;
            }
            Action::Adopt(v, store, receipt) => {
                if *receipt == [0; 32] {
                    return Err(CodecError::Inconsistent);
                }
                p.push(3);
                v.append(p)?;
                encode(p, store)?;
                p.extend(receipt);
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let owner = DdlExecutionOwner::read(r)?;
        let acceptance = bytes(r)?;
        let revision = r.u64()?;
        let principal = decode(r)?;
        let original = Empty::read(r)?;
        let action = match r.u8()? {
            1 => Action::Prepare,
            2 => Action::Observe(Observation::read(r)?),
            3 => Action::Adopt(Observation::read(r)?, decode(r)?, bytes(r)?),
            _ => return Err(CodecError::Kind),
        };
        let v = Self {
            owner,
            acceptance,
            revision,
            principal,
            original,
            action,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}

fn require_original_pair(
    source: &SourceIdentity,
    manifest: &ImmutableObjectRef,
    membership: &Hash,
    transaction: &ImmutableObjectRef,
    version: u8,
) -> Result<(), CodecError> {
    if *membership == [0; 32]
        || source.source_object_key(&format!("_pangrova/prepared/{}.manifest", hex(membership)))?
            != manifest.object_key
    {
        return Err(CodecError::Inconsistent);
    }
    let prefix = source.source_object_key(&format!("_transactions/{version}-"))?;
    if !transaction
        .object_key
        .strip_prefix(&prefix)
        .and_then(|s| s.strip_suffix(".txn"))
        .is_some_and(canonical_uuid)
    {
        return Err(CodecError::Inconsistent);
    }
    for r in [manifest, transaction] {
        if r.content_sha256 == [0; 32]
            || r.provider != source.provider()
            || r.scope_sha256 != source.exact_storage_scope_sha256
        {
            return Err(CodecError::Inconsistent);
        }
    }
    Ok(())
}

/// Primary by deployment and qualified name. Root and table ID are unique across names.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Row {
    Creation(Box<Intent>),
    Root(Box<SourceIdentity>),
    Table(Box<SourceIdentity>),
}
impl Row {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        let mut p = generation_prefix(g)?;
        let (index, digest) = match self {
            Self::Creation(intent) => return intent.key(g),
            Self::Root(source) => (2, source.table_root_sha256()?),
            Self::Table(source) => (3, digest(&source.table_uuid()?)),
        };
        p.extend([TAG, index]);
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        p.extend(digest);
        Ok(p)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Creation(v) => {
                p.push(1);
                v.append(p)
            }
            Self::Root(v) => {
                p.push(2);
                v.append(p)
            }
            Self::Table(v) => {
                p.push(3);
                v.append(p)
            }
        }
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Creation(Box::new(Intent::read(r)?))),
            2 => Ok(Self::Root(Box::new(SourceIdentity::read(r)?))),
            3 => Ok(Self::Table(Box::new(SourceIdentity::read(r)?))),
            _ => Err(CodecError::Kind),
        }
    }
}
pub fn creation_key(g: u64, target: &SourceIdentity) -> Result<Vec<u8>, CodecError> {
    let mut p = generation_prefix(g)?;
    p.extend([TAG, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    target.table.append(&mut p)?;
    encode(&mut p, &target.deployment_incarnation)?;
    Ok(p)
}
