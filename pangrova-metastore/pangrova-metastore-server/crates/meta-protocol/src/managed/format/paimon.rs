//! Paimon main-branch reference and its accepted SDK publication.
use super::{
    canonical_root, digest, hash, nonzero, FormatMembership, ManagedFormat, ManagedFormatIdentity,
    PaimonReferenceRevision, MAX_PAIMON_WIRE_BYTES,
};
use crate::{
    index::Hash,
    object::ImmutableObjectRef,
    storage::{CodecError, Cursor},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PaimonAccepted {
    pub fingerprint: Hash,
    pub parent_revision: PaimonReferenceRevision,
    pub parent_snapshot: u64,
    pub reference_revision: PaimonReferenceRevision,
    pub snapshot_id: u64,
    pub request_wire: ImmutableObjectRef,
    pub request_digest: Hash,
    pub membership: FormatMembership,
}

impl PaimonAccepted {
    pub(super) fn append(
        &self,
        p: &mut Vec<u8>,
        identity: &ManagedFormatIdentity,
    ) -> Result<(), CodecError> {
        nonzero(&self.fingerprint)?;
        nonzero(&self.request_digest)?;
        if self.parent_revision == self.reference_revision
            || self.parent_snapshot.checked_add(1) != Some(self.snapshot_id)
            || self.snapshot_id > i64::MAX as u64
        {
            return Err(CodecError::Inconsistent);
        }
        let request_key = self.membership.proof_namespace.request_key(
            identity,
            ManagedFormat::Paimon,
            self.fingerprint,
        )?;
        self.membership.proof_namespace.require_object(
            &self.request_wire,
            &request_key,
            MAX_PAIMON_WIRE_BYTES,
        )?;
        p.extend(self.fingerprint);
        self.parent_revision.append(p)?;
        p.extend(self.parent_snapshot.to_be_bytes());
        self.reference_revision.append(p)?;
        p.extend(self.snapshot_id.to_be_bytes());
        self.request_wire.append(p, MAX_PAIMON_WIRE_BYTES)?;
        p.extend(self.request_digest);
        self.membership
            .append(p, identity, ManagedFormat::Paimon, self.fingerprint)
    }

    pub(super) fn read(
        r: &mut Cursor<'_>,
        identity: &ManagedFormatIdentity,
    ) -> Result<Self, CodecError> {
        let fingerprint = hash(r)?;
        let v = Self {
            fingerprint,
            parent_revision: PaimonReferenceRevision::read(r)?,
            parent_snapshot: r.u64()?,
            reference_revision: PaimonReferenceRevision::read(r)?,
            snapshot_id: r.u64()?,
            request_wire: ImmutableObjectRef::read(r, MAX_PAIMON_WIRE_BYTES)?,
            request_digest: hash(r)?,
            membership: FormatMembership::read(r, identity, ManagedFormat::Paimon, fingerprint)?,
        };
        v.append(&mut Vec::new(), identity)?;
        Ok(v)
    }
}

/// Original main-only Paimon reference_revision/snapshot_id; nonempty head
/// must bind exact same accepted publication. No mirrored native snapshot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PaimonHead {
    pub identity: ManagedFormatIdentity,
    pub head_revision: u64,
    pub reference_revision: PaimonReferenceRevision,
    pub snapshot_id: u64,
    pub schema_id: u64,
    pub schema_fingerprint: Hash,
    pub initial_schema: ImmutableObjectRef,
    pub accepted: Option<PaimonAccepted>,
}

impl PaimonHead {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.identity.append(p)?;
        if self.head_revision == 0
            || self.head_revision > i64::MAX as u64
            || self.snapshot_id > i64::MAX as u64
            || self.schema_id > i64::MAX as u64
        {
            return Err(CodecError::Bounds);
        }
        nonzero(&self.schema_fingerprint)?;
        // The qualified Paimon SDK selects the main branch's precise schema by ID.
        // Its unparsed JSON and native fingerprint remain independently verified by the connector.
        let (_, _, prefix) = canonical_root(&self.identity.table_root)?;
        self.identity
            .require_original_object(&self.initial_schema, MAX_PAIMON_WIRE_BYTES)?;
        if self.initial_schema.object_key != format!("{prefix}/schema/schema-{}", self.schema_id) {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.head_revision.to_be_bytes());
        self.reference_revision.append(p)?;
        p.extend(self.snapshot_id.to_be_bytes());
        p.extend(self.schema_id.to_be_bytes());
        p.extend(self.schema_fingerprint);
        self.initial_schema.append(p, MAX_PAIMON_WIRE_BYTES)?;
        match &self.accepted {
            None if self.snapshot_id == 0 => p.push(0),
            Some(a)
                if self.snapshot_id > 0
                    && a.reference_revision == self.reference_revision
                    && a.snapshot_id == self.snapshot_id =>
            {
                p.push(1);
                a.append(p, &self.identity)?
            }
            _ => return Err(CodecError::Inconsistent),
        }
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let identity = ManagedFormatIdentity::read(r)?;
        let head_revision = r.u64()?;
        let reference_revision = PaimonReferenceRevision::read(r)?;
        let snapshot_id = r.u64()?;
        let schema_id = r.u64()?;
        let schema_fingerprint = hash(r)?;
        let initial_schema = ImmutableObjectRef::read(r, MAX_PAIMON_WIRE_BYTES)?;
        let accepted = match r.u8()? {
            0 => None,
            1 => Some(PaimonAccepted::read(r, &identity)?),
            _ => return Err(CodecError::Kind),
        };
        let v = Self {
            identity,
            head_revision,
            reference_revision,
            snapshot_id,
            schema_id,
            schema_fingerprint,
            initial_schema,
            accepted,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }

    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        Ok(digest(b"PANGROVA-META-PAIMON-HEAD-V17\0", &p))
    }

    pub fn publish(
        &self,
        expected_head: Hash,
        accepted: PaimonAccepted,
    ) -> Result<Self, CodecError> {
        if self.commitment()? != expected_head
            || accepted.parent_revision != self.reference_revision
            || accepted.parent_snapshot != self.snapshot_id
            || accepted.reference_revision == self.reference_revision
        {
            return Err(CodecError::Inconsistent);
        }
        let v = Self {
            identity: self.identity.clone(),
            head_revision: self
                .head_revision
                .checked_add(1)
                .ok_or(CodecError::Bounds)?,
            reference_revision: accepted.reference_revision,
            snapshot_id: accepted.snapshot_id,
            schema_id: self.schema_id,
            schema_fingerprint: self.schema_fingerprint,
            initial_schema: self.initial_schema.clone(),
            accepted: Some(accepted),
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
