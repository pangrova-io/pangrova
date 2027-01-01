// SPDX-License-Identifier: Apache-2.0
//! Foreground APPEND identities: an SDK metadata slot is never a data-file
//! winner, an Iceberg snapshot, a grant to read, or the catalog head.
use super::super::{
    IcebergSnapshot, ManagedIcebergTable, ManagedTableTarget,
    catalog::{append_name, read_name, source_prefix},
    table::{append_location, read_location, uuid_bytes},
};
use crate::{
    command::framed,
    index::Hash,
    managed::format::canonical_root,
    object::{
        ImmutableObjectRef, ImmutableObjectTarget,
        transfer::{OriginalAction, OriginalProof, OriginalTransferCuts},
    },
    source::{
        input::FrameTransferPhase,
        publication::DdlExecutionOwner,
        quality::{QualityScope, WriteQualityQuery},
    },
    storage::{CodecError, Cursor, PersistedLogId},
};
use sha2::{Digest, Sha256};

const MAX_SDK_BYTES: u64 = 64 * 1024 * 1024;
fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    let h = r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
    if h == [0; 32] {
        return Err(CodecError::Bounds);
    }
    Ok(h)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrdinaryAppendOwner {
    pub write: WriteQualityQuery,
    pub policy: Hash,
    pub parent: Hash,
    pub table_root: String,
    pub base_uri: String,
    pub base: ImmutableObjectRef,
}

impl OrdinaryAppendOwner {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.write.statement_sha256()?;
        self.write
            .owner
            .require_query(self.write.owner.execution_id.as_bytes())?;
        if !(1..i64::MAX as u64).contains(&self.write.expected_head_revision)
            || self.policy == [0; 32]
            || self.parent == [0; 32]
            || self.base.scope_sha256 == [0; 32]
            || self.base.content_sha256 == [0; 32]
        {
            return Err(CodecError::Inconsistent);
        }
        self.base.append(&mut Vec::new(), MAX_SDK_BYTES)?;
        let (provider, bucket, prefix) = canonical_root(&self.table_root)?;
        let (actual, host, key) = canonical_root(&self.base_uri)?;
        if provider != actual
            || host != bucket
            || self.base.provider != provider
            || self.base.object_key != key
            || !key
                .strip_prefix(prefix)
                .is_some_and(|s| s.starts_with("/metadata/"))
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    /// A matching name or a readable old version is not a write reservation.
    pub fn matches(&self, current: &ManagedIcebergTable, active_policy: Hash) -> bool {
        let target = &self.write.scope.target;
        self.validate().is_ok()
            && self.write.expected_head_revision == 1
            && active_policy == self.policy
            && current.tenant == target.tenant
            && current.catalog == target.catalog
            && current.catalog_incarnation == target.catalog_incarnation
            && current.catalog_revision == self.write.scope.catalog_revision
            && current.namespace == target.schema
            && current.table == target.table
            && current.table_uuid == target.table_uuid
            && current.location == self.table_root
            && current.metadata_location == self.base_uri
            && current
                .ordinary
                .as_ref()
                .is_some_and(|v| v.metadata == self.base)
            && IcebergSnapshot::ordinary_first_write(current, active_policy)
                .ok()
                .is_some_and(|v| v.head_sha256 == self.parent)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        let w = &self.write;
        w.owner.append(p)?;
        p.extend(w.acceptance_sha256);
        append_name(p, &w.scope.principal)?;
        p.extend(w.scope.authorization_revision.to_be_bytes());
        w.scope.target.append(p)?;
        p.extend(w.scope.catalog_revision.to_be_bytes());
        p.extend(w.expected_head_revision.to_be_bytes());
        p.extend(w.commit_fingerprint);
        p.extend(self.policy);
        p.extend(self.parent);
        append_location(p, &self.table_root)?;
        append_location(p, &self.base_uri)?;
        self.base.append(p, MAX_SDK_BYTES)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let owner = DdlExecutionOwner::read(r)?;
        let acceptance_sha256 = hash(r)?;
        let principal = read_name(r)?;
        let authorization_revision = r.u64()?;
        let target = ManagedTableTarget::read(r)?;
        let catalog_revision = r.u64()?;
        let value = Self {
            write: WriteQualityQuery {
                owner,
                acceptance_sha256,
                scope: QualityScope {
                    principal,
                    authorization_revision,
                    target,
                    catalog_revision,
                },
                expected_head_revision: r.u64()?,
                commit_fingerprint: hash(r)?,
            },
            policy: hash(r)?,
            parent: hash(r)?,
            table_root: read_location(r)?,
            base_uri: read_location(r)?,
            base: ImmutableObjectRef::read(r, MAX_SDK_BYTES)?,
        };
        value.validate()?;
        Ok(value)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-ORDINARY-ICEBERG-APPEND-OWNER-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
    pub fn slot_prefix(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        let mut p = source_prefix(g, 9)?;
        framed(&mut p, self.write.owner.execution_id.as_bytes())?;
        Ok(p)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrdinaryAppendObject {
    pub owner: OrdinaryAppendOwner,
    pub id: [u8; 16],
    pub uri: String,
    pub target: ImmutableObjectTarget,
}

impl OrdinaryAppendObject {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.owner.validate()?;
        uuid_bytes(self.id)?;
        if self.id.as_slice() != &Sha256::digest(self.uri.as_bytes())[..16] {
            return Err(CodecError::Inconsistent);
        }
        self.target.append(&mut Vec::new(), MAX_SDK_BYTES)?;
        let (provider, bucket, root) = canonical_root(&self.owner.table_root)?;
        let (actual, host, key) = canonical_root(&self.uri)?;
        let Some(child) = key
            .strip_prefix(root)
            .and_then(|s| s.strip_prefix("/metadata/"))
        else {
            return Err(CodecError::Inconsistent);
        };
        if provider != actual
            || host != bucket
            || child.is_empty()
            || child.contains('/')
            || self.uri == self.owner.base_uri
            || !(child.ends_with(".avro")
                || child.ends_with(".metadata.json")
                || child.ends_with(".metadata.json.gz"))
            || self.target.provider != provider
            || self.target.scope_sha256 != self.owner.base.scope_sha256
            || self.target.object_key != key
            || self.target.content_sha256 == [0; 32]
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        let mut p = self.owner.slot_prefix(g)?;
        p.extend(self.id);
        Ok(p)
    }
    /// One global claim per provider/scope/URI, not one claim per execution:
    /// different writers cannot submit the same native path.
    pub fn claim_key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        let mut p = source_prefix(g, 10)?;
        p.extend(self.target.scope_sha256);
        p.extend(Sha256::digest(self.uri.as_bytes()));
        Ok(p)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        self.owner.append(p)?;
        p.extend(self.id);
        append_location(p, &self.uri)?;
        self.target.append(p, MAX_SDK_BYTES)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            owner: OrdinaryAppendOwner::read(r)?,
            id: uuid_bytes(r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?)?,
            uri: read_location(r)?,
            target: ImmutableObjectTarget::read(r, MAX_SDK_BYTES)?,
        };
        v.validate()?;
        Ok(v)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrdinaryAppendTransfer {
    pub slot: OrdinaryAppendObject,
    pub action: OriginalAction,
}
impl OrdinaryAppendTransfer {
    pub fn operation_id(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-ORDINARY-ICEBERG-APPEND-SLOT-OP-V17\0".to_vec();
        self.slot.append(&mut p)?;
        p.push(self.action.number());
        Ok(Sha256::digest(p).into())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.slot.append(p)?;
        if matches!(self.action, OriginalAction::Commit(_)) {
            return Err(CodecError::Kind);
        }
        p.push(self.action.number());
        if let Some(v) = self.action.proof() {
            if v.start_sha256 == [0; 32] {
                return Err(CodecError::Inconsistent);
            }
            self.slot
                .target
                .require_matches(&v.revision, MAX_SDK_BYTES)?;
            p.extend(v.start_sha256);
            v.revision.append(p, MAX_SDK_BYTES)?;
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let slot = OrdinaryAppendObject::read(r)?;
        let action = match r.u8()? {
            1 => OriginalAction::Reserve,
            2 => OriginalAction::Start,
            t @ (3 | 4) => {
                let v = OriginalProof {
                    start_sha256: hash(r)?,
                    revision: ImmutableObjectRef::read(r, MAX_SDK_BYTES)?,
                };
                if t == 3 {
                    OriginalAction::Ack(v)
                } else {
                    OriginalAction::Verify(v)
                }
            }
            _ => return Err(CodecError::Kind),
        };
        let v = Self { slot, action };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrdinaryAppendSlot {
    pub slot: OrdinaryAppendObject,
    pub reserved: PersistedLogId,
    pub phase: FrameTransferPhase,
    pub cuts: OriginalTransferCuts,
}
impl OrdinaryAppendSlot {
    pub fn last(&self) -> PersistedLogId {
        self.cuts
            .verified_cut()
            .or(self.cuts.ack_cut())
            .or(self.cuts.start_cut())
            .unwrap_or(self.reserved)
    }
    pub fn advance(
        &mut self,
        action: &OriginalAction,
        digest: Hash,
        cut: PersistedLogId,
    ) -> Result<(), CodecError> {
        if !matches!(
            action,
            OriginalAction::Start | OriginalAction::Ack(_) | OriginalAction::Verify(_)
        ) {
            return Err(CodecError::Kind);
        }
        let (phase, cuts) = self.phase.advance_original(
            self.cuts,
            action,
            digest,
            cut,
            &self.slot.target,
            MAX_SDK_BYTES,
        )?;
        cuts.require_reservation(self.reserved, cut)?;
        self.phase = phase;
        self.cuts = cuts;
        Ok(())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
        self.slot.append(p)?;
        self.reserved.append_payload(p);
        self.phase.append(p, &self.slot.target, MAX_SDK_BYTES)?;
        self.cuts.append(self.phase.chronology(), p)?;
        let last = self.last();
        if last.index != revision {
            return Err(CodecError::Inconsistent);
        }
        self.cuts.require_reservation(self.reserved, last)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let slot = OrdinaryAppendObject::read(r)?;
        let reserved = PersistedLogId::read_payload(r)?;
        let phase = FrameTransferPhase::read(r, MAX_SDK_BYTES)?;
        let cuts = OriginalTransferCuts::read(phase.chronology(), r)?;
        Ok(Self {
            slot,
            reserved,
            phase,
            cuts,
        })
    }
}

/// Private journal-owner cursor. Its digest is echoed in the observed bytes;
/// a public catalog read or a different principal cannot be used as a slot page.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrdinaryAppendPage {
    pub owner: OrdinaryAppendOwner,
    pub after: Option<[u8; 16]>,
    pub maximum: u16,
}
impl OrdinaryAppendPage {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        if !(1..=64).contains(&self.maximum) {
            return Err(CodecError::Bounds);
        }
        let mut b = vec![1];
        self.owner.append(&mut b)?;
        b.push(u8::from(self.after.is_some()));
        if let Some(id) = self.after {
            b.extend(uuid_bytes(id)?);
        }
        b.extend(self.maximum.to_be_bytes());
        Ok(b)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        if bytes.len() > 32 * 1024 {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(bytes);
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let owner = OrdinaryAppendOwner::read(&mut r)?;
        let after = match r.u8()? {
            0 => None,
            1 => Some(uuid_bytes(
                r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            )?),
            _ => return Err(CodecError::Kind),
        };
        let value = Self {
            owner,
            after,
            maximum: r.u16()?,
        };
        r.finish()?;
        if value.encode()?.as_slice() != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(value)
    }
    pub fn response(&self, rows: &[Box<OrdinaryAppendSlot>]) -> Result<Vec<u8>, CodecError> {
        if rows.len() > self.maximum as usize {
            return Err(CodecError::Bounds);
        }
        let mut p = vec![1];
        p.extend(Sha256::digest(self.encode()?));
        p.extend((rows.len() as u16).to_be_bytes());
        let mut prior = self.after;
        for r in rows {
            if r.slot.owner != self.owner || prior.is_some_and(|p| p >= r.slot.id) {
                return Err(CodecError::Inconsistent);
            }
            r.slot.validate()?;
            p.extend(r.slot.id);
            append_location(&mut p, &r.slot.uri)?;
            let mut target = Vec::new();
            r.slot.target.append(&mut target, MAX_SDK_BYTES)?;
            framed(&mut p, &target)?;
            r.phase.append(&mut p, &r.slot.target, MAX_SDK_BYTES)?;
            if p.len() > 1024 * 1024 {
                return Err(CodecError::Bounds);
            }
            prior = Some(r.slot.id);
        }
        Ok(p)
    }
}
pub struct OrdinaryAppendObservation {
    pub exact: Vec<u8>,
    pub valid_through: crate::command::InstantValue,
}

/// The native journal's original prepared positive snapshot for the exact same foreground writer.
/// This projection cannot advance the journal or authorize a metadata write.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrdinaryAppendPreparation {
    pub owner: OrdinaryAppendOwner,
    pub next_uri: String,
    pub metadata: ImmutableObjectRef,
    pub snapshot: u64,
    pub sequence: u64,
    pub membership: Hash,
}
impl OrdinaryAppendPreparation {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = vec![1];
        self.owner.append(&mut out)?;
        let (provider, bucket, prefix) = canonical_root(&self.owner.table_root)?;
        let (kind, host, key) = canonical_root(&self.next_uri)?;
        if self.snapshot == 0
            || self.snapshot > i64::MAX as u64
            || self.sequence != self.owner.write.expected_head_revision
            || self.membership == [0; 32]
            || self.next_uri == self.owner.base_uri
            || kind != provider
            || host != bucket
            || self.metadata.provider != provider
            || self.metadata.scope_sha256 != self.owner.base.scope_sha256
            || self.metadata.object_key != key
            || !key
                .strip_prefix(prefix)
                .is_some_and(|p| p.starts_with("/metadata/"))
        {
            return Err(CodecError::Inconsistent);
        }
        append_location(&mut out, &self.next_uri)?;
        self.metadata.append(&mut out, MAX_SDK_BYTES)?;
        out.extend(self.snapshot.to_be_bytes());
        out.extend(self.sequence.to_be_bytes());
        out.extend(self.membership);
        Ok(out)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        if bytes.len() > 32 * 1024 {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(bytes);
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let v = Self {
            owner: OrdinaryAppendOwner::read(&mut r)?,
            next_uri: read_location(&mut r)?,
            metadata: ImmutableObjectRef::read(&mut r, MAX_SDK_BYTES)?,
            snapshot: r.u64()?,
            sequence: r.u64()?,
            membership: hash(&mut r)?,
        };
        r.finish()?;
        if v.encode()?.as_slice() != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}

#[cfg(test)]
mod preparation_tests {
    use super::*;
    use crate::object::ObjectProvider;

    #[test]
    fn preparation_rejects_changed_positive_metadata_uri_scope_and_sdk_sequence() {
        let base = ImmutableObjectRef {
            provider: ObjectProvider::Oss,
            scope_sha256: [11; 32],
            object_key: "table/metadata/v1".into(),
            version_id: "oss-original-v1".into(),
            size_bytes: 48,
            content_sha256: [13; 32],
        };
        let owner = OrdinaryAppendOwner {
            write: WriteQualityQuery {
                scope: QualityScope {
                    principal: "writer".into(),
                    authorization_revision: 2,
                    catalog_revision: 3,
                    target: ManagedTableTarget {
                        tenant: "tenant".into(),
                        catalog: "lake".into(),
                        catalog_incarnation: "inc".into(),
                        schema: "db".into(),
                        table: "docs".into(),
                        table_uuid: [14; 16],
                    },
                },
                owner: DdlExecutionOwner {
                    execution_id: "run".into(),
                    owner_id: "coord".into(),
                    owner_incarnation: "leader".into(),
                    fence: 3,
                    coordinator_enrollment_revision: 1,
                    coordinator_certificate_sha256: [3; 32],
                },
                acceptance_sha256: [4; 32],
                expected_head_revision: 1,
                commit_fingerprint: [5; 32],
            },
            policy: [6; 32],
            parent: [7; 32],
            table_root: "oss://bucket/table".into(),
            base_uri: "oss://bucket/table/metadata/v1".into(),
            base: base.clone(),
        };
        let new = OrdinaryAppendPreparation {
            owner,
            next_uri: "oss://bucket/table/metadata/v2".into(),
            metadata: ImmutableObjectRef {
                object_key: "table/metadata/v2".into(),
                version_id: "oss-original-v2".into(),
                content_sha256: [14; 32],
                ..base
            },
            snapshot: 73,
            sequence: 1,
            membership: [9; 32],
        };
        let bytes = new.encode().unwrap();
        assert_eq!(OrdinaryAppendPreparation::decode(&bytes).unwrap(), new);
        let mut other = new.clone();
        other.sequence = 2;
        assert!(other.encode().is_err());
        other.owner.write.expected_head_revision = 2;
        assert_eq!(OrdinaryAppendPreparation::decode(&other.encode().unwrap()).unwrap(),other);
        other.sequence = 1;
        assert!(other.encode().is_err());
        let mut other = new.clone();
        other.next_uri = "oss://other/table/metadata/v2".into();
        assert!(other.encode().is_err());
        let mut other = new.clone();
        other.metadata.scope_sha256 = [10; 32];
        assert!(other.encode().is_err());
        let mut changed = bytes.clone();
        changed.push(0);
        assert!(OrdinaryAppendPreparation::decode(&changed).is_err());
        assert!(OrdinaryAppendPreparation::decode(&bytes[..bytes.len() - 1]).is_err());
    }
}
