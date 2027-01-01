// SPDX-License-Identifier: Apache-2.0
//! One immutable source use of an original refresh. A separate reverse hold
//! prevents retention decisions until the exact original owner is drained.
use super::*;
use crate::{
    index::Hash,
    managed::format::MAX_NATIVE_METADATA_BYTES,
    source::{
        acl::{IcebergReadMember, IcebergReadRole},
        publication::DdlExecutionOwner,
        session::{SqlOwner, hash},
    },
    storage::PersistedLogId,
};
use sha2::{Digest, Sha256};
pub(super) const RETAINED_SOURCE: u8 = 21;
pub(super) const RETAINED_HOLD: u8 = 22;
const MAX_MEMBERS: usize = 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum RetainedRole {
    Target = 1,
    Before = 2,
    BasePhysical = 3,
}
impl RetainedRole {
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Target),
            2 => Ok(Self::Before),
            3 => Ok(Self::BasePhysical),
            _ => Err(CodecError::Kind),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OriginalSourceProof {
    Native {
        membership_sha256: Hash,
        canonical: Vec<u8>,
    },
    Signed {
        roster_sha256: Hash,
        members: Vec<IcebergReadMember>,
    },
    Empty {
        declaration_sha256: Hash,
    },
}
impl OriginalSourceProof {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Native {
                membership_sha256,
                canonical,
            } => {
                require_hash(membership_sha256)?;
                if canonical.is_empty() || canonical.len() > 32 * 1024 {
                    return Err(CodecError::Bounds);
                }
                let mut digest = Sha256::new();
                digest.update(b"PANGROVA-META-NATIVE-FORMAT-MEMBERSHIP-V1\0");
                digest.update(canonical);
                if <[u8; 32]>::from(digest.finalize()) != *membership_sha256 {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                p.extend(membership_sha256);
                framed(p, canonical)?;
            }
            Self::Signed {
                roster_sha256,
                members,
            } => {
                require_hash(roster_sha256)?;
                if members.is_empty() || members.len() > MAX_MEMBERS {
                    return Err(CodecError::Bounds);
                }
                p.push(2);
                p.extend(roster_sha256);
                p.extend((members.len() as u16).to_be_bytes());
                for member in members {
                    p.push(member.role as u8);
                    member.revision.append(p, MAX_NATIVE_METADATA_BYTES)?;
                }
            }
            Self::Empty { declaration_sha256 } => {
                require_hash(declaration_sha256)?;
                p.push(3);
                p.extend(declaration_sha256);
            }
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Native {
                membership_sha256: hash(r)?,
                canonical: read_frame(r, 32 * 1024)?,
            }),
            2 => {
                let roster_sha256 = hash(r)?;
                let n = r.u16()? as usize;
                if n == 0 || n > MAX_MEMBERS {
                    return Err(CodecError::Bounds);
                }
                let mut members = Vec::with_capacity(n);
                for _ in 0..n {
                    let role = match r.u8()? {
                        1 => IcebergReadRole::ManifestList,
                        2 => IcebergReadRole::Manifest,
                        3 => IcebergReadRole::Data,
                        4 => IcebergReadRole::Delete,
                        _ => return Err(CodecError::Kind),
                    };
                    members.push(IcebergReadMember {
                        role,
                        revision: ImmutableObjectRef::read(r, MAX_NATIVE_METADATA_BYTES)?,
                    });
                }
                Ok(Self::Signed {
                    roster_sha256,
                    members,
                })
            }
            3 => Ok(Self::Empty {
                declaration_sha256: hash(r)?,
            }),
            _ => Err(CodecError::Kind),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetainedLogicalSource {
    pub original: LogicalDependency,
    pub generation: [u8; 16],
    pub generation_revision: u64,
}
impl RetainedLogicalSource {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.original.name.append(p)?;
        identifier(&self.original.catalog_incarnation)?;
        framed(p, self.original.catalog_incarnation.as_bytes())?;
        if self.original.incarnation == [0; 16]
            || self.generation == [0; 16]
            || self.generation_revision == 0
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.original.incarnation);
        p.extend(self.generation);
        p.extend(self.generation_revision.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            original: LogicalDependency {
                name: TableIdentity::read(r)?,
                catalog_incarnation: string(r)?,
                incarnation: id(r)?,
            },
            generation: id(r)?,
            generation_revision: r.u64()?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetainedSourceUse {
    pub owner: DdlExecutionOwner,
    pub acceptance: Hash,
    pub subject: SqlOwner,
    pub incarnation: [u8; 16],
    pub definition_revision: u64,
    pub role: RetainedRole,
    pub source: ManagedTableTarget,
    pub logical: Option<RetainedLogicalSource>,
    pub catalog_revision: u64,
    pub root: String,
    pub metadata_uri: String,
    pub metadata: ImmutableObjectRef,
    pub head_revision: u64,
    pub snapshot: Option<u64>,
    pub head_sha256: Hash,
    pub proof: OriginalSourceProof,
    pub held_at: PersistedLogId,
    pub released: Option<ScheduleTerminal>,
}
impl RetainedSourceUse {
    pub fn matches_refresh(&self, refresh: &Refresh) -> bool {
        let [source] = refresh.request.identity.sources.as_slice() else {
            return false;
        };
        match (&self.logical, source) {
            (None, MaterializationSource::Iceberg(original)) => {
                self.source == *original && refresh.source_heads.as_slice() == [self.head_revision]
                    && refresh.first_snapshot.as_ref().is_none_or(|first| {
                        self.head_revision == 2 && self.snapshot == Some(first.target_snapshot)
                            && self.head_sha256 == first.target_head_sha256
                            && matches!(self.proof, OriginalSourceProof::Native { .. })
                    })
            }
            (Some(logical), MaterializationSource::Logical(original)) => {
                logical.original == *original
                    && refresh.source_heads.as_slice() == [logical.generation_revision]
            }
            _ => false,
        }
    }
    pub fn metadata_reference(&self) -> Result<Vec<u8>, CodecError> {
        let mut bytes = Vec::new();
        self.metadata
            .append(&mut bytes, MAX_NATIVE_METADATA_BYTES)?;
        Ok(bytes)
    }
    pub fn proof_digest(&self) -> Hash {
        match &self.proof {
            OriginalSourceProof::Native {
                membership_sha256, ..
            } => *membership_sha256,
            OriginalSourceProof::Signed { roster_sha256, .. } => *roster_sha256,
            OriginalSourceProof::Empty { declaration_sha256 } => *declaration_sha256,
        }
    }
    pub fn attempt(&self) -> [u8; 16] {
        refresh::execution_generation(&self.owner.execution_id)
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        let mut p = retained_source_prefix(g, &self.owner.execution_id)?;
        p.push(self.role as u8);
        Ok(p)
    }
    fn original(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        use crate::managed::format::canonical_root;
        self.owner.append(p)?;
        require_hash(&self.acceptance)?;
        p.extend(self.acceptance);
        self.subject.append(p)?;
        if self.subject.tenant != self.source.tenant
            || self.incarnation == [0; 16]
            || self.definition_revision == 0
            || self.definition_revision >= self.held_at.index
            || self.catalog_revision == 0
            || self.head_revision == 0
            || self.snapshot.is_some_and(|s| s == 0 || s > i64::MAX as u64)
            || self.snapshot.is_none() != matches!(&self.proof, OriginalSourceProof::Empty { .. })
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.incarnation);
        p.extend(self.definition_revision.to_be_bytes());
        p.push(self.role as u8);
        self.source.append(p)?;
        p.extend(self.catalog_revision.to_be_bytes());
        let (provider, bucket, root_key) = canonical_root(&self.root)?;
        let (metadata_provider, metadata_bucket, metadata_key) =
            canonical_root(&self.metadata_uri)?;
        if provider != metadata_provider
            || bucket != metadata_bucket
            || self.metadata.provider != provider
            || self.metadata.object_key != metadata_key
            || !metadata_key
                .strip_prefix(root_key)
                .is_some_and(|v| v.starts_with("/metadata/"))
        {
            return Err(CodecError::Inconsistent);
        }
        let metadata_parent = format!("{}/metadata/", self.root.trim_end_matches('/'));
        if !self.metadata_uri.starts_with(&metadata_parent) || self.metadata_uri.len() > 4096 {
            return Err(CodecError::Inconsistent);
        }
        framed(p, self.root.as_bytes())?;
        framed(p, self.metadata_uri.as_bytes())?;
        self.metadata.append(p, MAX_NATIVE_METADATA_BYTES)?;
        p.extend(self.head_revision.to_be_bytes());
        p.extend(self.snapshot.unwrap_or(0).to_be_bytes());
        require_hash(&self.head_sha256)?;
        p.extend(self.head_sha256);
        if let OriginalSourceProof::Signed {
            roster_sha256,
            members,
        } = &self.proof
        {
            let mut body = b"PANGROVA-SIGNED-ICEBERG-MEMBERS-V1\0".to_vec();
            body.extend(self.source.table_uuid);
            body.extend(self.head_revision.to_be_bytes());
            body.extend(self.snapshot.ok_or(CodecError::Inconsistent)?.to_be_bytes());
            self.metadata.append(&mut body, MAX_NATIVE_METADATA_BYTES)?;
            body.extend((members.len() as u16).to_be_bytes());
            let mut previous = "";
            let mut lists = 0;
            let mut manifests = 0;
            for member in members {
                let exact = &member.revision;
                let key = exact.object_key.as_str();
                if exact.provider != self.metadata.provider
                    || exact.scope_sha256 != self.metadata.scope_sha256
                    || exact.content_sha256 == [0; 32]
                    || key <= previous
                    || key == self.metadata.object_key
                    || !key
                        .strip_prefix(root_key)
                        .is_some_and(|v| v.starts_with('/'))
                {
                    return Err(CodecError::Inconsistent);
                }
                previous = key;
                match member.role {
                    IcebergReadRole::ManifestList => lists += 1,
                    IcebergReadRole::Manifest => manifests += 1,
                    _ => {}
                }
                body.push(member.role as u8);
                exact.append(&mut body, MAX_NATIVE_METADATA_BYTES)?;
            }
            if lists != 1
                || manifests == 0
                || <[u8; 32]>::from(Sha256::digest(body)) != *roster_sha256
            {
                return Err(CodecError::Inconsistent);
            }
        }
        self.proof.append(p)?;
        if self.held_at.index == 0 {
            return Err(CodecError::Inconsistent);
        }
        self.held_at.append_payload(p);
        if let Some(logical) = &self.logical {
            if self.role != RetainedRole::Target
                || logical.original.name.tenant != self.source.tenant
                || logical.original.name.catalog != self.source.catalog
                || logical.original.catalog_incarnation != self.source.catalog_incarnation
                || logical.generation_revision >= self.held_at.index
                || self.source.schema != CANDIDATE_SCHEMA
                || !self.source.table.starts_with(CANDIDATE_PREFIX)
                || self.snapshot.is_none()
            {
                return Err(CodecError::Inconsistent);
            }
            p.push(0x76);
            logical.append(p)?;
        }
        Ok(())
    }
    pub fn original_digest(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-RETAINED-SOURCE-USE-V17\0".to_vec();
        self.original(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
    pub fn hold(&self) -> Result<RetainedSourceHold, CodecError> {
        Ok(RetainedSourceHold {
            table_uuid: self.source.table_uuid,
            snapshot: self.snapshot,
            metadata_sha256: self.metadata.content_sha256,
            execution: self.owner.execution_id.clone(),
            role: self.role,
            held_revision: self.held_at.index,
            use_sha256: self.original_digest()?,
        })
    }
    pub(super) fn append(&self, p: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
        self.original(p)?;
        match &self.released {
            None if revision == self.held_at.index => p.push(0),
            Some(terminal)
                if terminal.execution_id == self.owner.execution_id
                    && terminal.terminal_revision >= self.held_at.index
                    && revision > terminal.terminal_revision =>
            {
                p.push(1);
                terminal.append(p)?;
            }
            _ => return Err(CodecError::Inconsistent),
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let owner = DdlExecutionOwner::read(r)?;
        let acceptance = hash(r)?;
        let subject = SqlOwner::read(r)?;
        let incarnation = id(r)?;
        let definition_revision = r.u64()?;
        let role = RetainedRole::read(r)?;
        let source = ManagedTableTarget::read(r)?;
        let catalog_revision = r.u64()?;
        let root = String::from_utf8(read_frame(r, 4096)?).map_err(|_| CodecError::Utf8)?;
        let metadata_uri = String::from_utf8(read_frame(r, 4096)?).map_err(|_| CodecError::Utf8)?;
        let metadata = ImmutableObjectRef::read(r, MAX_NATIVE_METADATA_BYTES)?;
        let head_revision = r.u64()?;
        let raw = r.u64()?;
        let snapshot = (raw != 0).then_some(raw);
        let head_sha256 = hash(r)?;
        let proof = OriginalSourceProof::read(r)?;
        let held_at = PersistedLogId::read_payload(r)?;
        let logical = if r.rest.first() == Some(&0x76) {
            r.u8()?;
            Some(RetainedLogicalSource::read(r)?)
        } else {
            None
        };
        let released = match r.u8()? {
            0 => None,
            1 => Some(ScheduleTerminal::read(r)?),
            _ => return Err(CodecError::Kind),
        };
        Ok(Self {
            owner,
            acceptance,
            subject,
            incarnation,
            definition_revision,
            role,
            source,
            logical,
            catalog_revision,
            root,
            metadata_uri,
            metadata,
            head_revision,
            snapshot,
            head_sha256,
            proof,
            held_at,
            released,
        })
    }
}

pub(super) fn append_commitment(
    value: Option<Hash>,
    origin: Option<history::AttemptOrigin>,
    p: &mut Vec<u8>,
) -> Result<(), CodecError> {
    if let Some(value) = value {
        if origin.is_none() {
            return Err(CodecError::Inconsistent);
        }
        require_hash(&value)?;
        p.push(0x7d);
        p.extend(value);
    }
    Ok(())
}
pub(super) fn read_commitment(r: &mut Cursor<'_>) -> Result<Option<Hash>, CodecError> {
    if r.rest.is_empty() {
        return Ok(None);
    }
    if r.u8()? != 0x7d {
        return Err(CodecError::Kind);
    }
    let value = hash(r)?;
    require_hash(&value)?;
    Ok(Some(value))
}
pub fn retained_source_prefix(g: u64, execution: &str) -> Result<Vec<u8>, CodecError> {
    if execution.is_empty() || execution.len() > 1024 {
        return Err(CodecError::Bounds);
    }
    let mut p = prefix(g, RETAINED_SOURCE)?;
    framed(&mut p, execution.as_bytes())?;
    Ok(p)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetainedSourceHold {
    pub table_uuid: [u8; 16],
    pub snapshot: Option<u64>,
    pub metadata_sha256: Hash,
    pub execution: String,
    pub role: RetainedRole,
    pub held_revision: u64,
    pub use_sha256: Hash,
}
impl RetainedSourceHold {
    pub fn prefix(g: u64, table: [u8; 16]) -> Result<Vec<u8>, CodecError> {
        if table == [0; 16] {
            return Err(CodecError::Inconsistent);
        }
        let mut p = prefix(g, RETAINED_HOLD)?;
        p.extend(table);
        Ok(p)
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        let mut p = Self::prefix(g, self.table_uuid)?;
        p.extend(self.snapshot.unwrap_or(0).to_be_bytes());
        require_hash(&self.metadata_sha256)?;
        p.extend(self.metadata_sha256);
        framed(&mut p, self.execution.as_bytes())?;
        p.push(self.role as u8);
        Ok(p)
    }
    pub(super) fn append(&self, p: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
        self.key(1)?;
        if self.held_revision != revision
            || self.execution.is_empty()
            || self.execution.len() > 1024
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.table_uuid);
        p.extend(self.snapshot.unwrap_or(0).to_be_bytes());
        p.extend(self.metadata_sha256);
        framed(p, self.execution.as_bytes())?;
        p.push(self.role as u8);
        p.extend(self.held_revision.to_be_bytes());
        require_hash(&self.use_sha256)?;
        p.extend(self.use_sha256);
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let table_uuid = id(r)?;
        let raw = r.u64()?;
        let snapshot = (raw != 0).then_some(raw);
        let metadata_sha256 = hash(r)?;
        let execution = String::from_utf8(read_frame(r, 1024)?).map_err(|_| CodecError::Utf8)?;
        let role = RetainedRole::read(r)?;
        let held_revision = r.u64()?;
        let use_sha256 = hash(r)?;
        Ok(Self {
            table_uuid,
            snapshot,
            metadata_sha256,
            execution,
            role,
            held_revision,
            use_sha256,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object::ObjectProvider;

    fn original() -> RetainedSourceUse {
        RetainedSourceUse {
            owner: DdlExecutionOwner {
                execution_id: "refresh-original".into(),
                owner_id: "coordinator".into(),
                owner_incarnation: "original-boot".into(),
                fence: 3,
                coordinator_certificate_sha256: [2; 32],
                coordinator_enrollment_revision: 1,
            },
            acceptance: [3; 32],
            subject: SqlOwner {
                tenant: "tenant".into(),
                principal: "alice".into(),
            },
            incarnation: [4; 16],
            definition_revision: 5,
            role: RetainedRole::Target,
            source: ManagedTableTarget {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                catalog_incarnation: "lake-1".into(),
                schema: "raw".into(),
                table: "items".into(),
                table_uuid: [5; 16],
            },
            logical: None,
            catalog_revision: 2,
            root: "s3://bucket/root/items".into(),
            metadata_uri: "s3://bucket/root/items/metadata/v1.json".into(),
            metadata: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [6; 32],
                object_key: "root/items/metadata/v1.json".into(),
                version_id: "version-exact".into(),
                size_bytes: 128,
                content_sha256: [7; 32],
            },
            head_revision: 1,
            snapshot: None,
            head_sha256: [8; 32],
            proof: OriginalSourceProof::Empty {
                declaration_sha256: [9; 32],
            },
            held_at: PersistedLogId {
                term: 2,
                node_id: 1,
                index: 10,
            },
            released: None,
        }
    }
    #[test]
    fn retained_target_keeps_original_identity_after_release() {
        let row = original();
        let hold = row.hold().unwrap();
        let digest = row.original_digest().unwrap();
        let key = row.key(1).unwrap();
        let active = MaterializationCell::RetainedSource(Box::new(row.clone()));
        let reverse = MaterializationCell::RetainedHold(Box::new(hold.clone()));
        assert_eq!(
            MaterializationCell::decode(&active.encode(10).unwrap()).unwrap(),
            (10, active)
        );
        assert_eq!(
            MaterializationCell::decode(&reverse.encode(10).unwrap()).unwrap(),
            (10, reverse)
        );
        let mut released = row.clone();
        released.released = Some(ScheduleTerminal {
            execution_id: row.owner.execution_id.clone(),
            terminal_event: [11; 16],
            terminal_revision: 12,
            settled_at: InstantValue {
                epoch_second: 110,
                nano: 0,
            },
        });
        assert_eq!(released.original_digest().unwrap(), digest);
        assert_eq!(released.key(1).unwrap(), key);
        let complete = MaterializationCell::RetainedSource(Box::new(released));
        assert!(
            complete.encode(12).is_err(),
            "terminal itself is not physical retirement"
        );
        assert_eq!(
            MaterializationCell::decode(&complete.encode(13).unwrap()).unwrap(),
            (13, complete)
        );
        let mut other = row.clone();
        other.metadata.version_id = "different-version".into();
        assert_ne!(other.hold().unwrap().use_sha256, hold.use_sha256);
        let mut wrong = row;
        wrong.snapshot = Some(1);
        assert!(
            wrong.original_digest().is_err(),
            "empty cannot masquerade as a snapshot"
        );
    }
    #[test]
    fn retained_empty_requires_original_provider_and_literal_metadata_key() {
        let mut wrong = original();
        wrong.metadata.object_key = "root/other/metadata/v1.json".into();
        assert!(wrong.original_digest().is_err());
        let mut wrong = original();
        wrong.metadata.provider = ObjectProvider::Oss;
        assert!(wrong.original_digest().is_err());
        let mut wrong = original();
        wrong.held_at.index = wrong.definition_revision;
        assert!(wrong.original_digest().is_err());
    }
}
