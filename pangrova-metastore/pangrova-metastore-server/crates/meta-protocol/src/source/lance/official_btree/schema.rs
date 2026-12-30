// SPDX-License-Identifier: Apache-2.0
//! Original OSS B-tree field discovery, before any Native B-tree build. The existing
//! production connector sends this manifest-only first page to the independent *observer*,
//! not to the builder. Parsing it cannot issue a task or authorize provider I/O.
use super::claim::Original;
use super::{canonical, digest, exact, hash, Hash, ImmutableObjectRef, ObjectProvider};
use meta_capability::original_v2::pangrova::protocol::v2::{
    DatasetScanPartitionsRequest as Request, DatasetScanPartitionsResult as ResultBody,
};
use prost::Message;
use std::collections::BTreeSet;
pub struct Cut<'a> {
    /// A genuine applied qualification, not a caller-created enrollment or grant.
    pub original: &'a Original,
    pub manifest: &'a ImmutableObjectRef,
    pub path: &'a str,
    pub catalog_fingerprint: Hash,
    pub origin_catalog_revision: u64,
    pub control_epoch: u64,
    pub deadline_ms: u64,
    pub provider_budget: u64,
    pub policy_context: &'a str,
}
/// Matches the original DeferredAuthorizationScope.raw(table,{id},table) JSON. Duplicates,
/// changes to the privilege, read mode, target, masks, column, or additional keys are not equivalent.
pub fn original_scope(table: &crate::source::acl::TableIdentity) -> Option<Vec<u8>> {
    let c = serde_json::to_string(&table.catalog).ok()?;
    let s = serde_json::to_string(&table.schema).ok()?;
    let t = serde_json::to_string(&table.table).ok()?;
    let key = format!(r#""catalog":{c},"schema":{s},"table":{t}"#);
    let select = format!(
        r#"{{{key},"columns":["id"],"privilege":"SELECT","readMode":"RAW_READ","rowFilter":null,"columnMasks":{{}}}}"#
    );
    let alter = format!(
        r#"{{{key},"columns":[],"privilege":"ALTER","readMode":"NONE","rowFilter":null,"columnMasks":{{}}}}"#
    );
    Some(format!(r#"{{"permissions":[{select},{alter}],"definition":null}}"#).into_bytes())
}
/// No unchecked request can be used as the basis for a result. Construction is restricted
/// to the exact claim, actor, original version, observer and original immutable receipt.
#[derive(Debug)]
pub struct Checked(Request);
impl Checked {
    pub fn original(&self) -> &Request {
        &self.0
    }
}
impl Cut<'_> {
    pub fn request(&self, raw: &[u8]) -> Option<Checked> {
        if raw.len() > 32 * 1024 {
            return None;
        }
        let x: Request = canonical(raw)?;
        let c = &self.original.intent.source;
        let s = &c.source;
        let worker = &self.original.observer.fence.identity;
        let catalog = x.catalog.as_ref()?;
        let snapshot = x.accepted_snapshot.as_ref()?;
        let a = x.original_oss_selected_owner.as_ref()?;
        let lease = a.execution_owner.as_ref()?;
        let w = a.worker.as_ref()?;
        let sec = x.security.as_ref()?;
        let receipt = x.retained_manifest.as_ref()?;
        let shape = Request {
            catalog: x.catalog.clone(),
            security: x.security.clone(),
            dataset_uri: x.dataset_uri.clone(),
            version: x.version,
            physical_schema_sha256: x.physical_schema_sha256.clone(),
            deadline_epoch_ms: x.deadline_epoch_ms,
            page_size: 1,
            include_original_fields: true,
            accepted_snapshot: x.accepted_snapshot.clone(),
            retained_manifest: x.retained_manifest.clone(),
            metadata_budget_bytes: x.metadata_budget_bytes,
            original_oss_selected_owner: x.original_oss_selected_owner.clone(),
            original_schema_authorization_scope: original_scope(&s.table)?,
            ..Default::default()
        };
        if shape != x
            || catalog.catalog_name != s.table.catalog
            || catalog.connector_provider != "lance"
            || catalog.catalog_incarnation_id != s.deployment_incarnation
            || catalog.catalog_revision != s.deployment_revision
            || self.catalog_fingerprint == [0; 32]
            || hash(&catalog.configuration_fingerprint) != Some(self.catalog_fingerprint)
            || snapshot.catalog.as_ref() != Some(catalog)
            || sec.tenant_id != c.actor.tenant
            || sec.principal != c.actor.principal
            || !sec.active_roles.is_empty()
            || sec.policy_context_hash != self.policy_context
            || x.dataset_uri != s.dataset_uri
            || x.version != c.version
            || hash(&x.physical_schema_sha256) != Some(self.original.schema)
            || x.deadline_epoch_ms != self.deadline_ms
            || self.deadline_ms == 0
            || a.execution_id != c.owner.execution_id
            || a.control_epoch != self.control_epoch
            || self.control_epoch == 0
            || lease.owner_id != c.owner.owner_id
            || lease.owner_incarnation != c.owner.owner_incarnation
            || c.owner.fence <= 0
            || lease.fencing_token != c.owner.fence as u64
            || a.worker_id != worker.worker_id
            || w.admission_domain_id != worker.admission_domain_id
            || w.incarnation_id != worker.incarnation_id
            || snapshot.tenant_id != s.table.tenant
            || snapshot.table_id != s.table_id
            || snapshot.table_generation != s.generation
            || snapshot.dataset_uri != s.dataset_uri
            || snapshot.version != c.version
            || snapshot.membership_id != super::hex(&c.fingerprint)
            || snapshot.naming_scheme != "V2"
            || snapshot.closure_profile != 0
            || snapshot.exact_revision_scope_sha256.as_slice() != s.exact_storage_scope_sha256
            || snapshot.accepted_origin_catalog_revision != self.origin_catalog_revision
            || self.origin_catalog_revision == 0
            || self.origin_catalog_revision > catalog.catalog_revision
            || snapshot.manifest_relative_path != self.path
            || receipt.relative_path != self.path
            || !exact(s, receipt, self.manifest)
            || self.manifest.provider != ObjectProvider::Oss
            || self.manifest.content_sha256 != self.original.manifest
            || snapshot.size_bytes != u64::try_from(self.manifest.size_bytes).ok()?
            || snapshot.size_bytes == 0
            || hash(&snapshot.manifest_sha256) != Some(self.original.manifest)
            || hash(&snapshot.physical_schema_sha256) != Some(self.original.schema)
            || x.metadata_budget_bytes != self.provider_budget
            || self.provider_budget < snapshot.size_bytes
            || self.provider_budget > super::MAX_META as u64
        {
            return None;
        }
        Some(Checked(x))
    }
}
/// Result of an actual matching SDK call. A caller must first authenticate the exact live
/// observer and the prior raw issued request; the result itself is not a grant or a queue.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Fields {
    pub id: i32,
    pub paid: u64,
    pub roster: Hash,
    pub original_result: Hash,
}
pub fn observed(checked: &Checked, raw: &[u8]) -> Option<Fields> {
    let request = checked.original();
    if raw.len() > 320 * 1024
        || !request.include_original_fields
        || request.page_size != 1
        || request.has_cursor
        || request.after_partition_id != 0
        || request.original_oss_selected_owner.is_none()
        || request.original_schema_authorization_scope.is_empty()
    {
        return None;
    }
    let r: ResultBody = canonical(raw)?;
    let s = request.accepted_snapshot.as_ref()?;
    let paid = r.retained_metadata_read_bytes?;
    if r.accepted_snapshot != request.accepted_snapshot
        || r.retained_manifest != request.retained_manifest
        || r.physical_schema_sha256 != request.physical_schema_sha256
        || r.manifest_sha256 != s.manifest_sha256
        || r.version != request.version
        || paid < s.size_bytes
        || paid > request.metadata_budget_bytes
        || r.selected_rows.is_some()
        || r.original_oss_blob_location.is_some()
        || r.total_partitions == 0
        || r.partitions.len() != 1
        || (r.total_partitions > 1) != r.has_more
        || r.original_fields.is_empty()
        || r.original_fields.len() > 256
    {
        return None;
    }
    let part = &r.partitions[0];
    let shape = meta_capability::original_v2::pangrova::protocol::v2::ScanPartitionDetail {
        partition_id: part.partition_id,
        physical_rows: part.physical_rows,
        visible_rows: part.visible_rows,
        manifest_sha256: part.manifest_sha256.clone(),
        physical_schema_sha256: part.physical_schema_sha256.clone(),
        accepted_snapshot: part.accepted_snapshot.clone(),
        ..Default::default()
    };
    if shape != *part
        || part.partition_id >= u32::MAX as u64
        || part.visible_rows.is_some_and(|n| n > part.physical_rows)
        || part.accepted_snapshot != r.accepted_snapshot
        || part.manifest_sha256 != r.manifest_sha256
        || part.physical_schema_sha256 != r.physical_schema_sha256
        || r.next_partition_id != if r.has_more { part.partition_id } else { 0 }
    {
        return None;
    }
    let mut names = BTreeSet::new();
    let mut ids = BTreeSet::new();
    let mut found = None;
    let mut roster = b"PANGROVA-LANCE-SDK-ORIGINAL-OSS-BTREE-FIELDS-V1\0".to_vec();
    for field in &r.original_fields {
        let id = field.field_id?;
        if id < 0
            || field.name.trim().is_empty()
            || field.name.len() > 1024
            || field.name.chars().any(|x| x < ' ' || x == '\x7f')
            || !names.insert(&field.name)
            || !ids.insert(id)
            || r.next_field_id.is_some_and(|next| next <= id)
        {
            return None;
        }
        if field.name == "id" {
            found = Some(id);
        }
        crate::command::framed(&mut roster, &field.encode_to_vec()).ok()?;
    }
    Some(Fields {
        id: found?,
        paid,
        roster: digest(&roster),
        original_result: digest(raw),
    })
}

#[cfg(test)]
pub(crate) mod tests;
