// SPDX-License-Identifier: Apache-2.0
//! The two immutable metadata versions which may one day be eligible for retirement.
//! There are deliberately no data, media, member pages or extent-pack objects in this type.
use super::*;
use crate::{
    object::ImmutableObjectRef,
    source::{
        prepare::OriginalQualifiedStageSeal,
        stage::{
            inventory::{MemberRole, OriginalStageSlot, SlotState},
            OriginalStageIssue,
        },
    },
};

const MAX_METADATA: u64 = 8 * 1024 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Custody {
    pub fingerprint: Hash,
    pub sealed: Hash,
    pub transaction_uuid: [u8; 16],
    pub manifest: ImmutableObjectRef,
    pub transaction: ImmutableObjectRef,
}

impl Custody {
    pub fn key_for(g: u64, fingerprint: &Hash) -> Result<Vec<u8>, CodecError> {
        require_hash(fingerprint)?;
        let mut p = generation_prefix(g)?;
        p.extend([TAG, 2]);
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        p.extend(fingerprint);
        Ok(p)
    }

    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        Self::key_for(g, &self.fingerprint)
    }

    /// Called only after the original independent observer has verified all actual slots, before their removal.
    pub(crate) fn observed(
        seal: &OriginalQualifiedStageSeal,
        issue: &OriginalStageIssue,
        slots: &[OriginalStageSlot],
    ) -> Result<Self, CodecError> {
        let mut manifest = None;
        let mut transaction = None;
        for slot in slots {
            let selected = match slot.member.role {
                MemberRole::Manifest => &mut manifest,
                MemberRole::Transaction => &mut transaction,
                _ => continue,
            };
            let SlotState::Verified { revision, .. } = &slot.state else {
                return Err(CodecError::Inconsistent);
            };
            if selected.is_some()
                || slot.fingerprint != seal.fingerprint
                || seal.source.source_object_key(&slot.member.relative_path)? != revision.object_key
            {
                return Err(CodecError::Inconsistent);
            }
            slot.target.require_matches(revision, MAX_METADATA)?;
            *selected = Some(revision.clone());
        }
        let result = Self {
            fingerprint: seal.fingerprint,
            sealed: seal.commitment()?,
            transaction_uuid: issue.transaction_uuid,
            manifest: manifest.ok_or(CodecError::Inconsistent)?,
            transaction: transaction.ok_or(CodecError::Inconsistent)?,
        };
        if !result.matches(seal, issue)? {
            return Err(CodecError::Inconsistent);
        }
        Ok(result)
    }

    pub fn matches(
        &self,
        seal: &OriginalQualifiedStageSeal,
        issue: &OriginalStageIssue,
    ) -> Result<bool, CodecError> {
        self.validate()?;
        let hex = meta_common::hex::encode_lower(&self.transaction_uuid);
        let uuid = format!(
            "{}-{}-{}-{}-{}",
            &hex[..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..]
        );
        let Some(base) = seal.candidate.version.checked_sub(1) else {
            return Ok(false);
        };
        let tx = format!("_transactions/{base}-{uuid}.txn");
        Ok(seal.fingerprint == self.fingerprint
            && seal.commitment()? == self.sealed
            && seal.candidate.manifest == self.manifest
            && issue.transaction_uuid == self.transaction_uuid
            && seal.source.source_object_key(&tx)? == self.transaction.object_key
            && self.transaction.provider == seal.source.provider()
            && self.transaction.scope_sha256 == seal.source.exact_storage_scope_sha256)
    }

    fn validate(&self) -> Result<(), CodecError> {
        require_hash(&self.fingerprint)?;
        require_hash(&self.sealed)?;
        self.manifest.validate(MAX_METADATA)?;
        self.transaction.validate(MAX_METADATA)?;
        if self.transaction_uuid == [0; 16]
            || self.manifest.provider != self.transaction.provider
            || self.manifest.scope_sha256 != self.transaction.scope_sha256
            || self.manifest.object_key == self.transaction.object_key
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        p.extend(self.fingerprint);
        p.extend(self.sealed);
        p.extend(self.transaction_uuid);
        self.manifest.append(p, MAX_METADATA)?;
        self.transaction.append(p, MAX_METADATA)
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            fingerprint: hash(r)?,
            sealed: hash(r)?,
            transaction_uuid: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            manifest: ImmutableObjectRef::read(r, MAX_METADATA)?,
            transaction: ImmutableObjectRef::read(r, MAX_METADATA)?,
        };
        value.validate()?;
        Ok(value)
    }
}
