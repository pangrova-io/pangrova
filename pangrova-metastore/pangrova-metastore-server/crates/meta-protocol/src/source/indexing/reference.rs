// SPDX-License-Identifier: Apache-2.0
//! A create-only SDK metadata candidate belonging to one real index generation and attempt.
//! The candidate is never the catalog pointer. The only successful publication is the managed table CAS.
pub mod observation;
pub mod audit;
pub mod base;
pub mod pointer;
use super::{
    build::{Id, Owner, TAG},
    *,
};
use crate::{
    index::Hash,
    object::{ImmutableObjectRef, ImmutableObjectTarget, ObjectProvider},
};
type Result<T> = std::result::Result<T, CodecError>;
pub const MAX: u64 = 64 * 1024 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Draft {
    pub attach: bool,
    pub operation: [u8; 16],
    pub table_uuid: [u8; 16],
    pub root: String,
    pub claim_revision: u64,
    pub pin_revision: u64,
    pub authorization_revision: u64,
    pub catalog_revision: u64,
    pub head_revision: u64,
    pub snapshot: u64,
    pub previous_uri: String,
    pub previous: ImmutableObjectRef,
    pub target_uri: String,
    pub target: ImmutableObjectTarget,
}
impl Draft {
    pub fn validate(&self) -> Result<()> {
        if self.operation == [0; 16]
            || self.table_uuid == [0; 16]
            || [
                self.claim_revision,
                self.pin_revision,
                self.authorization_revision,
                self.catalog_revision,
                self.head_revision,
                self.snapshot,
            ]
            .contains(&0)
        {
            return Err(CodecError::Bounds);
        }
        let provider = match self.previous.provider {
            ObjectProvider::S3 => "s3",
            ObjectProvider::Oss => "oss",
        };
        let namespace = self
            .root
            .strip_prefix(&format!("{provider}://"))
            .ok_or(CodecError::Kind)?;
        let (bucket, root) = namespace.split_once('/').ok_or(CodecError::Kind)?;
        if bucket.is_empty()
            || bucket.len() > 63
            || !bucket
                .bytes()
                .all(|v| v.is_ascii_lowercase() || v.is_ascii_digit() || v == b'.' || v == b'-')
            || root.ends_with('/')
        {
            return Err(CodecError::NonCanonical);
        }
        crate::object::require_object_key(root)?;
        self.previous.validate(MAX)?;
        self.target.validate(MAX)?;
        require_hash(&self.previous.scope_sha256)?;
        require_hash(&self.previous.content_sha256)?;
        require_hash(&self.target.content_sha256)?;
        if self.previous.provider != self.target.provider
            || self.previous.scope_sha256 != self.target.scope_sha256
            || self.previous.content_sha256 == self.target.content_sha256
            || self.previous.object_key == self.target.object_key
            || self.previous_uri != format!("{provider}://{bucket}/{}", self.previous.object_key)
            || self.target_uri != format!("{provider}://{bucket}/{}", self.target.object_key)
        {
            return Err(CodecError::Inconsistent);
        }
        let prefix = format!("{root}/metadata/");
        let old = self
            .previous
            .object_key
            .strip_prefix(&prefix)
            .ok_or(CodecError::NonCanonical)?;
        if old.is_empty() || old.contains('/') {
            return Err(CodecError::NonCanonical);
        }
        let name = crate::source::compaction::uuid(&self.operation);
        if ![".metadata.json", ".gz.metadata.json", ".metadata.json.gz"]
            .iter()
            .any(|ext| self.target.object_key == format!("{prefix}{name}{ext}"))
        {
            return Err(CodecError::NonCanonical);
        }
        Ok(())
    }
    pub(crate) fn append(&self, out: &mut Vec<u8>) -> Result<()> {
        self.validate()?;
        out.push(u8::from(self.attach));
        out.extend(self.operation);
        out.extend(self.table_uuid);
        field(out, &self.root, 4096)?;
        for n in [
            self.claim_revision,
            self.pin_revision,
            self.authorization_revision,
            self.catalog_revision,
            self.head_revision,
            self.snapshot,
        ] {
            out.extend(n.to_be_bytes())
        }
        field(out, &self.previous_uri, 8192)?;
        self.previous.append(out, MAX)?;
        field(out, &self.target_uri, 8192)?;
        self.target.append(out, MAX)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let data = Self {
            attach: match r.u8()? {
                0 => false,
                1 => true,
                _ => return Err(CodecError::Kind),
            },
            operation: bytes(r)?,
            table_uuid: bytes(r)?,
            root: text(r, 4096)?,
            claim_revision: r.u64()?,
            pin_revision: r.u64()?,
            authorization_revision: r.u64()?,
            catalog_revision: r.u64()?,
            head_revision: r.u64()?,
            snapshot: r.u64()?,
            previous_uri: text(r, 8192)?,
            previous: ImmutableObjectRef::read(r, MAX)?,
            target_uri: text(r, 8192)?,
            target: ImmutableObjectTarget::read(r, MAX)?,
        };
        data.validate()?;
        Ok(data)
    }
    pub fn digest(&self) -> Result<Hash> {
        let mut b = b"PANGROVA-ICEBERG-INDEX-REF-DRAFT-V1\0".to_vec();
        self.append(&mut b)?;
        Ok(Sha256::digest(b).into())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Transfer {
    pub id: Id,
    pub owner: Owner,
    pub draft: Draft,
    pub started_at: u64,
    pub acknowledged: Option<(u64, ImmutableObjectRef)>,
    pub verification: Option<(u64, Box<observation::Witness>)>,
    /// The exact committed catalog pointer revision, never a receipt invented by the SDK.
    pub published: Option<u64>,
}
impl Transfer {
    pub fn key(&self, g: u64) -> Result<Vec<u8>> {
        key(g, &self.id, &self.owner, self.draft.attach)
    }
    pub fn validate(&self) -> Result<()> {
        self.draft.validate()?;
        if self.started_at <= self.draft.pin_revision.max(self.draft.claim_revision) {
            return Err(CodecError::Inconsistent);
        }
        if let Some((cut, a)) = &self.acknowledged {
            if *cut <= self.started_at {
                return Err(CodecError::Inconsistent);
            }
            self.draft.target.require_matches(a, MAX)?;
        }
        if let Some((verified, witness)) = &self.verification {
            if *verified <= witness.acknowledged || !witness.matches(self)? {
                return Err(CodecError::Inconsistent);
            }
        }
        if self.published.is_some_and(|r| {
            r != self.draft.head_revision.checked_add(1).unwrap_or(0)
                || r == 0
                || self.verification.is_none()
        }) {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn acknowledge(&mut self, cut: u64, a: ImmutableObjectRef) -> Result<()> {
        self.draft.target.require_matches(&a, MAX)?;
        if self.acknowledged.is_some() || cut <= self.started_at {
            return Err(CodecError::Inconsistent);
        }
        self.acknowledged = Some((cut, a));
        self.validate()
    }
    pub(crate) fn append(&self, out: &mut Vec<u8>) -> Result<()> {
        self.validate()?;
        self.id.append(out)?;
        self.owner.append(out)?;
        self.draft.append(out)?;
        out.extend(self.started_at.to_be_bytes());
        if let Some((cut, a)) = &self.acknowledged {
            out.push(1);
            out.extend(cut.to_be_bytes());
            a.append(out, MAX)?;
        } else {
            out.push(0)
        }
        if let Some((cut, witness)) = &self.verification {
            out.push(1);
            out.extend(cut.to_be_bytes());
            witness.append(out)?;
        } else {
            out.push(0)
        }
        if let Some(r) = self.published {
            out.push(1);
            out.extend(r.to_be_bytes());
        } else {
            out.push(0)
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let data = Self {
            id: Id::read(r)?,
            owner: Owner::read(r)?,
            draft: Draft::read(r)?,
            started_at: r.u64()?,
            acknowledged: match r.u8()? {
                0 => None,
                1 => Some((r.u64()?, ImmutableObjectRef::read(r, MAX)?)),
                _ => return Err(CodecError::Kind),
            },
            verification: match r.u8()? {
                0 => None,
                1 => Some((r.u64()?, Box::new(observation::Witness::read(r)?))),
                _ => return Err(CodecError::Kind),
            },
            published: match r.u8()? {
                0 => None,
                1 => Some(r.u64()?),
                _ => return Err(CodecError::Kind),
            },
        };
        data.validate()?;
        Ok(data)
    }
}
pub fn key(g: u64, id: &Id, owner: &Owner, attach: bool) -> Result<Vec<u8>> {
    let mut p = generation_prefix(g)?;
    p.extend([TAG, 8]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    id.append(&mut p)?;
    field(&mut p, &owner.attempt, 512)?;
    p.push(u8::from(attach));
    Ok(p)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn original(key: &str, version: &str, bytes: u8) -> ImmutableObjectRef {
        ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [2; 32],
            content_sha256: [bytes; 32],
            size_bytes: 14,
            object_key: key.into(),
            version_id: version.into(),
        }
    }
    fn draft() -> Draft {
        let operation = [4; 16];
        let base = "warehouse/t/metadata/base.metadata.json";
        let key = format!(
            "warehouse/t/metadata/{}.metadata.json",
            crate::source::compaction::uuid(&operation)
        );
        Draft {
            attach: true,
            operation,
            table_uuid: [3; 16],
            root: "s3://bucket/warehouse/t".into(),
            claim_revision: 11,
            pin_revision: 11,
            catalog_revision: 7,
            authorization_revision: 6,
            head_revision: 3,
            snapshot: 71,
            previous_uri: format!("s3://bucket/{base}"),
            previous: original(base, "provider-base", 12),
            target_uri: format!("s3://bucket/{key}"),
            target: ImmutableObjectTarget {
                provider: ObjectProvider::S3,
                scope_sha256: [2; 32],
                content_sha256: [14; 32],
                size_bytes: 14,
                object_key: key,
            },
        }
    }
    #[test]
    fn attach_candidate_cannot_be_retargeted_become_publication_or_lose_original_ack() {
        let d = draft();
        d.validate().unwrap();
        let mut changed = d.clone();
        changed.target.object_key = changed.previous.object_key.clone();
        assert!(changed.validate().is_err());
        let mut changed = d.clone();
        changed.target_uri = changed.target_uri.replace("s3://bucket/", "s3://other/");
        assert!(changed.validate().is_err());
        let mut changed = d.clone();
        changed.target.scope_sha256 = [9; 32];
        assert!(changed.validate().is_err());
        let mut changed = d.clone();
        changed.operation = [5; 16];
        assert!(changed.validate().is_err());
        let mut record = Transfer {
            id: Id {
                index: [8; 16],
                generation: 2,
            },
            owner: Owner {
                coordinator: "a".into(),
                incarnation: "b".into(),
                certificate: [7; 32],
                enrollment: 1,
                attempt: "original-attempt".into(),
            },
            draft: d.clone(),
            started_at: 10,
            acknowledged: None,
            verification: None,
            published: None,
        };
        assert!(record.validate().is_err());
        record.started_at = 12;
        record.validate().unwrap();
        let ack = original(&d.target.object_key, "actual-provider-v2", 14);
        assert!(record.acknowledge(12, ack.clone()).is_err());
        let mut wrong = ack.clone();
        wrong.content_sha256 = [13; 32];
        assert!(record.acknowledge(13, wrong).is_err());
        record.acknowledge(13, ack).unwrap();
        let mut wire = Vec::new();
        record.append(&mut wire).unwrap();
        let mut r = Cursor::new(&wire);
        assert_eq!(record, Transfer::read(&mut r).unwrap());
        r.finish().unwrap();
        let other = original(&d.target.object_key, "different-version", 14);
        assert!(record.acknowledge(14, other).is_err());
        record.published = Some(4);
        assert!(record.validate().is_err());
    }
}
