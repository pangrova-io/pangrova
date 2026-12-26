//! Iceberg current metadata location and its accepted SDK publication.
use super::{
    digest, hash, nonzero, optional_hash, read_optional_hash, FormatMembership, ManagedFormat,
    ManagedFormatIdentity, MAX_NATIVE_METADATA_BYTES,
};
use crate::{
    index::Hash,
    object::ImmutableObjectRef,
    storage::{CodecError, Cursor},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergAccepted {
    pub fingerprint: Hash,
    pub parent_fingerprint: Option<Hash>,
    pub snapshot_id: u64,
    pub sequence_number: u64,
    pub membership: FormatMembership,
    pub declaration_sha256: Hash,
}

impl IcebergAccepted {
    pub(super) fn append(
        &self,
        p: &mut Vec<u8>,
        identity: &ManagedFormatIdentity,
    ) -> Result<(), CodecError> {
        nonzero(&self.fingerprint)?;
        nonzero(&self.declaration_sha256)?;
        if self.snapshot_id == 0
            || self.snapshot_id > i64::MAX as u64
            || self.sequence_number == 0
            || self.sequence_number > i64::MAX as u64
            || (self.sequence_number == 1) != self.parent_fingerprint.is_none()
            || self.parent_fingerprint == Some(self.fingerprint)
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.fingerprint);
        optional_hash(p, self.parent_fingerprint)?;
        p.extend(self.snapshot_id.to_be_bytes());
        p.extend(self.sequence_number.to_be_bytes());
        self.membership
            .append(p, identity, ManagedFormat::Iceberg, self.fingerprint)?;
        p.extend(self.declaration_sha256);
        Ok(())
    }

    pub(super) fn read(
        r: &mut Cursor<'_>,
        identity: &ManagedFormatIdentity,
    ) -> Result<Self, CodecError> {
        let fingerprint = hash(r)?;
        let v = Self {
            fingerprint,
            parent_fingerprint: read_optional_hash(r)?,
            snapshot_id: r.u64()?,
            sequence_number: r.u64()?,
            membership: FormatMembership::read(r, identity, ManagedFormat::Iceberg, fingerprint)?,
            declaration_sha256: hash(r)?,
        };
        v.append(&mut Vec::new(), identity)?;
        Ok(v)
    }
}

/// Exact SDK JDBC iceberg_tables pointer: current metadata_location, previous
/// metadata_location, original TABLE identity. No independent external head.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergHead {
    pub identity: ManagedFormatIdentity,
    pub head_revision: u64,
    pub metadata: ImmutableObjectRef,
    pub previous_metadata: Option<ImmutableObjectRef>,
    pub declaration_sha256: Hash,
    pub accepted: Option<IcebergAccepted>,
}

impl IcebergHead {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.identity.append(p)?;
        if self.head_revision == 0 || self.head_revision > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        nonzero(&self.declaration_sha256)?;
        self.identity
            .require_original_object(&self.metadata, MAX_NATIVE_METADATA_BYTES)?;
        p.extend(self.head_revision.to_be_bytes());
        self.metadata.append(p, MAX_NATIVE_METADATA_BYTES)?;
        match &self.previous_metadata {
            None => p.push(0),
            Some(previous) => {
                self.identity
                    .require_original_object(previous, MAX_NATIVE_METADATA_BYTES)?;
                // Both are original members of this table. An Iceberg catalog pointer stores the URI,
                // so a new provider version at the same object key is not a new metadata location.
                if previous.object_key == self.metadata.object_key {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                previous.append(p, MAX_NATIVE_METADATA_BYTES)?;
            }
        }
        match &self.accepted {
            None => p.push(0),
            Some(accepted) => {
                if self.previous_metadata.is_none()
                    || accepted.declaration_sha256 != self.declaration_sha256
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                accepted.append(p, &self.identity)?;
            }
        }
        p.extend(self.declaration_sha256);
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let identity = ManagedFormatIdentity::read(r)?;
        let head_revision = r.u64()?;
        let metadata = ImmutableObjectRef::read(r, MAX_NATIVE_METADATA_BYTES)?;
        let previous_metadata = match r.u8()? {
            0 => None,
            1 => Some(ImmutableObjectRef::read(r, MAX_NATIVE_METADATA_BYTES)?),
            _ => return Err(CodecError::Kind),
        };
        let accepted = match r.u8()? {
            0 => None,
            1 => Some(IcebergAccepted::read(r, &identity)?),
            _ => return Err(CodecError::Kind),
        };
        let v = Self {
            identity,
            head_revision,
            metadata,
            previous_metadata,
            accepted,
            declaration_sha256: hash(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }

    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        Ok(digest(b"PANGROVA-META-ICEBERG-HEAD-V17\0", &p))
    }
    /// Original private SDK-proven ordinary append. Actual selected verified
    /// preparation must already have been produced by original stage owner.
    pub fn publish(
        &self,
        expected_head: Hash,
        base: &ImmutableObjectRef,
        next: ImmutableObjectRef,
        accepted: IcebergAccepted,
    ) -> Result<Self, CodecError> {
        if self.commitment()? != expected_head
            || base != &self.metadata
            || accepted.declaration_sha256 != self.declaration_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        let prior = self.accepted.as_ref();
        if accepted.parent_fingerprint != prior.map(|p| p.fingerprint)
            || accepted.sequence_number
                != prior
                    .map_or(0, |p| p.sequence_number)
                    .checked_add(1)
                    .ok_or(CodecError::Bounds)?
            || prior.is_some_and(|p| p.snapshot_id == accepted.snapshot_id)
        {
            return Err(CodecError::Inconsistent);
        }
        let v = Self {
            identity: self.identity.clone(),
            head_revision: self
                .head_revision
                .checked_add(1)
                .ok_or(CodecError::Bounds)?,
            metadata: next,
            previous_metadata: Some(base.clone()),
            declaration_sha256: self.declaration_sha256,
            accepted: Some(accepted),
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
