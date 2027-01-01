// SPDX-License-Identifier: Apache-2.0
//! Signed coordinates for an ordinary single-file Iceberg read. Membership,
//! privileges and exact metadata are always reselected by the authority.
use super::{
    IcebergInput, IcebergInputProvenance, IcebergInputRequest, IcebergReadPurpose, IcebergSnapshot,
};
use crate::source::acl::IcebergReadRole;
use sha2::{Digest, Sha256};

#[derive(Clone, Debug)]
pub struct IcebergTaskSelection {
    pub authorization_revision: u64,
    pub catalog: String,
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
    pub schema: String,
    pub table: String,
    pub table_uuid: [u8; 16],
    pub snapshot: IcebergSnapshot,
    pub roster_sha256: [u8; 32],
    pub data_sha256: [u8; 32],
}

impl IcebergTaskSelection {
    pub fn request(
        &self,
        tenant: &str,
        principal: &str,
        insert: bool,
    ) -> Option<IcebergInputRequest> {
        let request = IcebergInputRequest {
            tenant: tenant.into(),
            principal: principal.into(),
            authorization_revision: self.authorization_revision,
            catalog: self.catalog.clone(),
            catalog_incarnation: self.catalog_incarnation.clone(),
            catalog_revision: self.catalog_revision,
            schema: self.schema.clone(),
            table: self.table.clone(),
            table_uuid: Some(self.table_uuid),
            snapshot: Some(self.snapshot.clone()),
            purpose: if insert {
                IcebergReadPurpose::Write
            } else {
                IcebergReadPurpose::Select
            },
        };
        request.validate().ok()?;
        Some(request)
    }

    /// Reuse the snapshot and policy checks for a write without treating an
    /// output-handle digest as a source file.
    pub fn matches_write_target(&self, input: &IcebergInput) -> bool {
        let write=match input.provenance{
            IcebergInputProvenance::GeneratedWrite(proof)=>Some((proof,input.table.generated.is_some())),
            IcebergInputProvenance::OrdinaryPositiveWrite{policy,membership,fingerprint,sequence,..} =>
                Some((policy,input.snapshot.snapshot_id>0 && sequence.checked_add(1)==Some(input.snapshot.head_revision)
                    && input.snapshot.head_revision==input.table.head_revision && membership!=[0;32] && fingerprint!=[0;32])),
            IcebergInputProvenance::OrdinaryFirstWrite(proof)=>Some((proof,super::IcebergSnapshot::ordinary_first_write(&input.table,proof).as_ref()==Ok(&input.snapshot))),
            _=>None,
        };
        if let Some((authorized,allowed))=write {
            return allowed
                && self.roster_sha256 == authorized
                && self.snapshot == input.snapshot
                && self.table_uuid == input.table.table_uuid
                && !input.table.column_tags.requires_mask()
                && input.policy.row_filter.is_none()
                && !input.policy.columns.is_empty()
                && input.policy.members.is_empty()
                && input
                    .policy
                    .columns
                    .iter()
                    .all(|c| c.readable && c.mask.is_none());
        }
        self.matches_unfiltered_target(input)
    }

    pub fn matches_unfiltered_target(&self, input: &IcebergInput) -> bool {
        let p = &input.policy;
        if input.provenance != IcebergInputProvenance::SignedMetadata
            || input.snapshot != self.snapshot
            || input.table.table_uuid != self.table_uuid
            || p.members.is_empty()
            || input.table.column_tags.requires_mask()
            || p.row_filter.is_some()
            || p.columns.is_empty()
            || p.columns.iter().any(|c| !c.readable || c.mask.is_some())
            || p.roster_sha256().ok() != Some(self.roster_sha256)
        {
            return false;
        }
        true
    }

    /// The Worker can compare the exact revision in its physical split. The
    /// separately signed roster pins the content digest and all SDK members.
    pub fn admits(&self, input: &IcebergInput) -> bool {
        if !self.matches_unfiltered_target(input) {
            return false;
        }
        let p = &input.policy;
        let mut files = p
            .members
            .iter()
            .filter(|m| matches!(m.role, IcebergReadRole::Data | IcebergReadRole::Delete));
        let Some(data) = files.next() else {
            return false;
        };
        if data.role != IcebergReadRole::Data || files.next().is_some() {
            return false;
        }
        let Ok(raw) = data.canonical_reference() else {
            return false;
        };
        let Some(revision) = raw.strip_suffix(&data.revision.content_sha256) else {
            return false;
        };
        let mut message = b"PANGROVA-ICEBERG-SPLIT-V1\0".to_vec();
        if super::framed(&mut message, input.table.location.as_bytes()).is_err() {
            return false;
        }
        message.extend(revision);
        <[u8; 32]>::from(Sha256::digest(message)) == self.data_sha256
    }
}

/// Additional signed coordinates for a child task. Ownership, input,
/// acceptance and the execution ID come from the common task and its seal.
#[derive(Clone, Debug)]
pub struct QualityTaskApproval {
    pub parent: String,
    pub parent_token: i64,
    pub rule_id: u64,
    pub rule_revision: u64,
    pub stage: crate::task::window::QualityReadStage,
    pub expression_sha256: [u8; 32],
    pub write_commit_fingerprint: Option<[u8; 32]>,
}
