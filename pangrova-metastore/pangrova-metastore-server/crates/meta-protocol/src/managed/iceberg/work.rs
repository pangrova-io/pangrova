// SPDX-License-Identifier: Apache-2.0
//! An ordered ASYNC work index. The journal retains the one original proposal,
//! including the selected parent, policy, model revisions and SDK object version.
use super::{
    catalog::{append_name, read_name},
    next_revision, revision, uuid_bytes, ManagedIcebergCatalogAction, ManagedIcebergCatalogIntent,
};
use crate::{
    command::framed,
    index::Hash,
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::publication::DdlExecutionOwner,
    state::generation_prefix,
    storage::{CodecError, Cursor},
};
use sha2::{Digest, Sha256};

pub const GENERATED_WORK_TAG: u8 = 85;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GeneratedWork {
    pub tenant: String,
    pub table_uuid: [u8; 16],
    pub head_revision: u64,
    pub owner: DdlExecutionOwner,
    pub proposal_sha256: Hash,
}

impl GeneratedWork {
    pub fn for_intent(intent: &ManagedIcebergCatalogIntent) -> Result<Option<Self>, CodecError> {
        let ManagedIcebergCatalogAction::CommitTable {
            table_uuid,
            expected_head_revision,
            permit: Some(permit),
            ..
        } = &intent.action
        else {
            return Ok(None);
        };
        if permit.generated.is_none() {
            return Ok(None);
        }
        let mut proposal = b"PANGROVA-META-GENERATED-WORK-V17\0".to_vec();
        intent.append(&mut proposal)?;
        Ok(Some(Self {
            tenant: intent.tenant.clone(),
            table_uuid: *table_uuid,
            head_revision: next_revision(*expected_head_revision)?.ok_or(CodecError::Bounds)?,
            owner: permit.owner.clone(),
            proposal_sha256: Sha256::digest(proposal).into(),
        }))
    }

    pub fn all_prefix(generation: u64) -> Result<Vec<u8>, CodecError> {
        let mut key = generation_prefix(generation)?;
        key.extend([GENERATED_WORK_TAG, 1]);
        framed(&mut key, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        Ok(key)
    }

    pub fn prefix(generation: u64, tenant: &str) -> Result<Vec<u8>, CodecError> {
        let mut key = Self::all_prefix(generation)?;
        append_name(&mut key, tenant)?;
        Ok(key)
    }

    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        let mut key = Self::prefix(generation, &self.tenant)?;
        key.extend(uuid_bytes(self.table_uuid)?);
        key.extend(revision(self.head_revision)?.to_be_bytes());
        Ok(key)
    }

    pub(crate) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.proposal_sha256 == [0; 32] || self.head_revision < 2 {
            return Err(CodecError::Inconsistent);
        }
        append_name(out, &self.tenant)?;
        out.extend(uuid_bytes(self.table_uuid)?);
        out.extend(revision(self.head_revision)?.to_be_bytes());
        self.owner.append(out)?;
        out.extend(self.proposal_sha256);
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            tenant: read_name(r)?,
            table_uuid: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            head_revision: r.u64()?,
            owner: DdlExecutionOwner::read(r)?,
            proposal_sha256: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
        })
    }
}
