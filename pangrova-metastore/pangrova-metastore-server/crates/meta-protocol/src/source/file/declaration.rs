//! Immutable external producer declarations. Neither a managed table head nor
//! a read grant. All versions for one exact dataset occupy a bounded key range.
use super::*;

pub(crate) const DECLARATION_TAG: u8 = 73;
const MAX_URI_BYTES: usize = 8192;
const MAX_PATH_BYTES: usize = 4096;

fn text(value: &str, max: usize) -> Result<(), CodecError> {
    valid_bounded_text(value, max, false)?;
    if value.trim() != value {
        return Err(CodecError::NonCanonical);
    }
    Ok(())
}

pub fn declaration_prefix(
    generation: u64,
    tenant: &str,
    dataset: &str,
) -> Result<Vec<u8>, CodecError> {
    text(dataset, MAX_URI_BYTES)?;
    text(tenant, 1024)?;
    let mut key = generation_prefix(generation)?;
    key.extend([DECLARATION_TAG, 1]);
    framed(&mut key, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    framed(&mut key, tenant.as_bytes())?;
    key.extend(Sha256::digest(dataset.as_bytes()));
    Ok(key)
}

pub fn declaration_key(
    generation: u64,
    tenant: &str,
    dataset: &str,
    version: u64,
) -> Result<Vec<u8>, CodecError> {
    if version == 0 || version > i64::MAX as u64 {
        return Err(CodecError::Bounds);
    }
    let mut key = declaration_prefix(generation, tenant, dataset)?;
    key.extend(version.to_be_bytes());
    Ok(key)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExternalSnapshot {
    pub tenant: String,
    pub dataset_uri: String,
    pub version: u64,
    pub manifest_path: String,
    pub manifest_sha256: [u8; 32],
    pub schema_sha256: [u8; 32],
}

impl ExternalSnapshot {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        declaration_key(1, &self.tenant, &self.dataset_uri, self.version)?;
        framed(p, self.tenant.as_bytes())?;
        text(&self.manifest_path, MAX_PATH_BYTES)?;
        framed(p, self.dataset_uri.as_bytes())?;
        p.extend(self.version.to_be_bytes());
        framed(p, self.manifest_path.as_bytes())?;
        p.extend(self.manifest_sha256);
        p.extend(self.schema_sha256);
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            tenant: read_string(r, 1024, false)?,
            dataset_uri: read_string(r, MAX_URI_BYTES, false)?,
            version: r.u64()?,
            manifest_path: read_string(r, MAX_PATH_BYTES, false)?,
            manifest_sha256: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            schema_sha256: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotRegistration {
    pub snapshot: ExternalSnapshot,
    pub registered_at: InstantValue,
}

impl SnapshotRegistration {
    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        declaration_key(
            generation,
            &self.snapshot.tenant,
            &self.snapshot.dataset_uri,
            self.snapshot.version,
        )
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.snapshot.append(p)?;
        self.registered_at.validate()?;
        self.registered_at.append(p);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            snapshot: ExternalSnapshot::read(r)?,
            registered_at: InstantValue::read(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeclareSnapshotIntent {
    pub coordinator_certificate_sha256: [u8; 32],
    pub coordinator_enrollment_revision: u64,
    pub coordinator_id: String,
    pub coordinator_incarnation: String,
    pub principal: String,
    pub snapshot: ExternalSnapshot,
}

impl DeclareSnapshotIntent {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.coordinator_certificate_sha256 == [0; 32]
            || self.coordinator_enrollment_revision == 0
            || self.coordinator_enrollment_revision > i64::MAX as u64
        {
            return Err(CodecError::Bounds);
        }
        valid_named_text(&self.coordinator_id, MAX_COORDINATOR_TEXT)?;
        valid_named_text(&self.coordinator_incarnation, MAX_COORDINATOR_TEXT)?;
        p.extend(self.coordinator_certificate_sha256);
        p.extend(self.coordinator_enrollment_revision.to_be_bytes());
        string(p, &self.coordinator_id, MAX_COORDINATOR_TEXT * 4, false)?;
        string(
            p,
            &self.coordinator_incarnation,
            MAX_COORDINATOR_TEXT * 4,
            false,
        )?;
        text(&self.principal, 1024)?;
        framed(p, self.principal.as_bytes())?;
        self.snapshot.append(p)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            coordinator_certificate_sha256: r
                .take(32)?
                .try_into()
                .map_err(|_| CodecError::Truncated)?,
            coordinator_enrollment_revision: r.u64()?,
            coordinator_id: read_string(r, MAX_COORDINATOR_TEXT * 4, false)?,
            coordinator_incarnation: read_string(r, MAX_COORDINATOR_TEXT * 4, false)?,
            principal: read_string(r, 1024, false)?,
            snapshot: ExternalSnapshot::read(r)?,
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::publication::{
        validate_source_relative_record, SourceCell, SourceIntent, SourceOutcome,
    };

    #[test]
    fn declaration_identity_and_replay_preserve_every_digest() {
        let snapshot = ExternalSnapshot {
            tenant: "one".into(),
            dataset_uri: "s3://a/b".into(),
            version: 1,
            manifest_path: "manifest".into(),
            manifest_sha256: [3; 32],
            schema_sha256: [4; 32],
        };
        let intent = SourceIntent::DeclareSnapshot(Box::new(DeclareSnapshotIntent {
            coordinator_certificate_sha256: [7; 32],
            coordinator_enrollment_revision: 3,
            coordinator_id: "owner".into(),
            coordinator_incarnation: "current".into(),
            principal: "producer".into(),
            snapshot: snapshot.clone(),
        }));
        let mut encoded = intent.encode_body().unwrap();
        assert_eq!(SourceIntent::decode_body(53, &encoded).unwrap(), intent);
        encoded.push(1);
        assert!(SourceIntent::decode_body(53, &encoded).is_err());
        let mut receipt = Box::new(SnapshotRegistration {
            snapshot,
            registered_at: InstantValue {
                epoch_second: 25,
                nano: 5,
            },
        });
        let cell = SourceCell::SnapshotRegistration(receipt.clone());
        let key = cell.key(1).unwrap();
        let raw = cell.encode(3).unwrap();
        validate_source_relative_record(false, &key[9..], &raw).unwrap();
        let other = declaration_key(1, "two", "s3://a/b", 1).unwrap();
        assert!(validate_source_relative_record(false, &other[9..], &raw).is_err());
        intent
            .require_outcome(&SourceOutcome::SnapshotRegistration(receipt.clone(), true))
            .unwrap();
        receipt.snapshot.manifest_sha256[0] ^= 1;
        assert!(intent
            .require_outcome(&SourceOutcome::SnapshotRegistration(receipt, false))
            .is_err());
        assert!(declaration_key(1, "one", "s3://a/b", 0).is_err());
        assert!(declaration_key(1, "one", "s3://a/b", u64::MAX).is_err());
        assert!(declaration_key(1, "one", &"a".repeat(8193), 1).is_err());
    }
}
