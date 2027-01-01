//! Original input selected by a same-parent Blob or a separate held Stage FILE.
use super::*;
use meta_capability::original_v2::pangrova::protocol::v2::{
    LanceWriteBinding, OriginalArrowInputAllocation, OriginalArrowRetainedFileInput,
    OriginalArrowRetainedMediaInput, RuntimeCommandResponse,
};
use prost::Message;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Media {
    pub field: u32,
    pub input: Hash,
    pub joined_plan: Hash,
    pub source: SourceIdentity,
}
impl Media {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.field == 0 || self.field > i32::MAX as u32 {
            return Err(CodecError::Bounds);
        }
        nz(&self.input)?;
        nz(&self.joined_plan)?;
        p.extend(self.field.to_be_bytes());
        p.extend(self.input);
        p.extend(self.joined_plan);
        self.source.append(p)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            field: r.u32()?,
            input: h(r)?,
            joined_plan: h(r)?,
            source: SourceIdentity::read(r)?,
        })
    }
    pub fn from_original(
        head: &SourceHead,
        original: &LanceWriteBinding,
        execution: &str,
    ) -> Result<Self, CodecError> {
        let a = original
            .original_input_allocation
            .as_ref()
            .ok_or(CodecError::Inconsistent)?;
        let m = a.retained_media.as_ref().ok_or(CodecError::Inconsistent)?;
        if a.retained_file.is_some()
            || a.maximum_rows != 1
            || !a.write_column_names.contains(&m.destination_column)
        {
            return Err(CodecError::Inconsistent);
        }
        let v = Self::from_selection(head, m, execution)?;
        if m.selection
            .as_ref()
            .and_then(|s| s.accepted_snapshot.as_ref())
            != original.base_snapshot.as_ref()
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(v)
    }
    pub fn from_selection(
        head: &SourceHead,
        m: &OriginalArrowRetainedMediaInput,
        execution: &str,
    ) -> Result<Self, CodecError> {
        let b = head.accepted.as_ref().ok_or(CodecError::Inconsistent)?;
        let s = m.selection.as_ref().ok_or(CodecError::Inconsistent)?;
        let base = s
            .accepted_snapshot
            .as_ref()
            .ok_or(CodecError::Inconsistent)?;
        let p = m.original_plan.as_ref().ok_or(CodecError::Inconsistent)?;
        let root = s.extent_root.as_ref().ok_or(CodecError::Inconsistent)?;
        let desc = p.blob_descriptor.as_ref().ok_or(CodecError::Inconsistent)?;
        let payload = m.payload.as_ref().ok_or(CodecError::Inconsistent)?;
        if head.version == 0
            || b.version != head.version
            || s.field_id <= 0
            || s.field_id as u32 != b.blob_field_id
            || m.execution_id != execution
            || m.source_hold_id
                != format!("original-blob-write:{execution}:generation:0:attempt:retained-media")
            || m.destination_column.is_empty()
            || s.field_name != m.destination_column
            || p.field_name != s.field_name
            || p.is_null
            || !p.sdk_joined
            || !p
                .selection_sha256
                .as_ref()
                .is_some_and(|h| h.algorithm == 1 && h.digest == sha(&s.encode_to_vec()))
            || base.version != head.version
            || base.closure_profile != 2
            || s.closure_profile != 2
            || base.table_id != head.source.table_id
            || base.table_generation != head.source.generation
            || base.tenant_id != head.source.table.tenant
            || base.dataset_uri != head.source.dataset_uri
            || base.membership_id != crate::source::publication::hex(&b.membership_id)
            || !base
                .manifest_sha256
                .as_ref()
                .is_some_and(|h| h.algorithm == 1 && h.digest == b.manifest.content_sha256)
            || root.format_version != 1
            || root.version != b.version
            || root.publication_intent_sha256 != b.membership_id
            || root.blob_field_id != Some(s.field_id)
            || root.source_scope_sha256 != head.source.stable_scope(&head.schema_sha256)?
            || root.member_root_sha256 != b.extent_root_sha256
            || root.row_root_sha256 != b.extent_row_root_sha256
            || root.pack_sha256 != b.extent_pack.content_sha256
            || root.pack_index_sha256 != b.pack_index_sha256
            || root.pack_index_bytes != b.pack_index_bytes
            || root.rows != b.rows
            || root.data_objects != b.extent_member_count
            || root.data_bytes != b.extent_data_bytes
            || root.pack_bytes != b.extent_pack.size_bytes as u64
            || root.parent_pack_sha256.as_slice()
                != b.parent_pack_sha256
                    .as_ref()
                    .map_or(&[][..], |h| h.as_slice())
            || m.range_length == 0
            || !m
                .range_offset
                .checked_add(m.range_length)
                .is_some_and(|end| end <= desc.length)
            || !m
                .range_sha256
                .as_ref()
                .is_some_and(|h| h.algorithm == 1 && h.digest.len() == 32)
            || m.external_reference && !head.source.dataset_uri.starts_with("s3://")
            || desc.relative_path != payload.relative_path
            || payload.revision.is_none()
        {
            return Err(CodecError::Inconsistent);
        }
        // Exact protobuf RuntimeCommandResponse emitted by the original Worker. This reference must be
        // matched by its independently authenticated JOIN at the source registration/apply cut.
        let mut response = RuntimeCommandResponse {
            success: true,
            ..Default::default()
        };
        let any = response.payload.get_or_insert_with(Default::default);
        any.type_url = "type.googleapis.com/pangrova.protocol.v2.LanceBlobPlanResult".into();
        any.value = p.encode_to_vec();
        Ok(Self {
            field: s.field_id as u32,
            input: sha(&m.encode_to_vec()),
            joined_plan: sha(&response.encode_to_vec()),
            source: head.source.clone(),
        })
    }
}
/// The live pin is checked separately at every issuance and commit.
pub fn file_digest(
    head: &SourceHead, allocation: &OriginalArrowInputAllocation, execution: &str,
) -> Result<Hash, CodecError> {
    let file = allocation.retained_file.as_ref().ok_or(CodecError::Inconsistent)?;
    let snapshot = file.source_snapshot.as_ref().ok_or(CodecError::Inconsistent)?;
    let revision = file.revision.as_ref().ok_or(CodecError::Inconsistent)?;
    if head.version == 0 || head.accepted.is_none() || !head.source.dataset_uri.starts_with("s3://")
        || allocation.retained_media.is_some() || allocation.maximum_rows != 1
        || file.destination_column.is_empty() || !allocation.write_column_names.contains(&file.destination_column)
        || file.execution_id != execution || file.source_hold_id != format!("stage-file-read:{execution}")
        || snapshot.tenant_id != head.source.table.tenant || snapshot.table_id == head.source.table_id
        || !snapshot.dataset_uri.starts_with("s3://") || snapshot.dataset_uri == head.source.dataset_uri
        || revision.provider != 1 || !revision.size_bytes.is_some_and(|size|
            size > 0 && size <= 8 * 1024 * 1024 && size <= allocation.maximum_object_bytes)
    {
        return Err(CodecError::Inconsistent);
    }
    Ok(file_hash(file))
}

pub fn file_hash(file: &OriginalArrowRetainedFileInput) -> Hash {
    sha(&file.encode_to_vec())
}

pub fn matches_file(
    file: &OriginalArrowRetainedFileInput, input: &Hash,
    q: &crate::source::file::import::retained::Selection,
    root: &crate::source::file::import::retained::Root,
    configuration: &Hash,
) -> bool {
    use meta_capability::original_v2::pangrova::protocol::v2::Checksum;
    let matches = |checksum: Option<&Checksum>, h: &Hash| {
        checksum.is_some_and(|v| v.algorithm == 1 && v.digest.as_slice() == h)
    };
    let Some(s) = &file.source_snapshot else { return false };
    let Some(catalog) = &s.catalog else { return false };
    let Some(revision) = &file.revision else { return false };
    let src = &q.source;
    let fingerprint = crate::source::publication::hex(&q.fingerprint);
    file_hash(file) == *input && file.execution_id == q.owner.execution_id
        && file.source_hold_id == format!("stage-file-read:{}", q.owner.execution_id)
        && file.source_schema == src.table.schema && file.source_table == src.table.table
        && file.source_column == q.field && !file.destination_column.is_empty()
        && file.exact_locator == root.locator && file.mime_type == root.mime
        && file.file_publication_id == crate::source::compaction::uuid(&q.publication)
        && root.winner.target.id == q.publication && matches(file.content_sha256.as_ref(), &root.winner.target.content)
        && revision.provider == 1 && root.winner.target.provider == 1
        && revision.scope_sha256 == root.backend && revision.object_key == root.winner.target.key
        && revision.version_id == root.winner.version && revision.size_bytes == Some(root.bytes)
        && catalog.catalog_name == src.table.catalog && catalog.connector_provider == "lance"
        && catalog.catalog_incarnation_id == src.deployment_incarnation
        && catalog.catalog_revision == src.deployment_revision
        && matches(catalog.configuration_fingerprint.as_ref(), configuration)
        && s.table_id == src.table_id && s.table_generation == src.generation && s.dataset_uri == src.dataset_uri
        && s.version == q.version && s.tenant_id == src.table.tenant && s.membership_id == fingerprint
        && s.manifest_relative_path == format!("_pangrova/prepared/{fingerprint}.manifest")
        && matches(s.manifest_sha256.as_ref(), &q.manifest) && matches(s.physical_schema_sha256.as_ref(), &q.schema)
        && s.size_bytes == q.manifest_bytes && s.naming_scheme == "V2" && s.closure_profile == 0
        && s.accepted_origin_catalog_revision == src.deployment_revision
        && s.exact_revision_scope_sha256 == src.exact_storage_scope_sha256
}

pub(super) fn matches_original(
    source: &OriginalTaskSource,
    head: &SourceHead,
    original: &LanceWriteBinding,
    execution: &str,
) -> bool {
    let Some(a) = original.original_input_allocation.as_ref() else { return false };
    match (source, a.retained_media.as_ref(), a.retained_file.as_ref()) {
        (OriginalTaskSource::LanceRetainedMedia(v), Some(_), None) => {
            Media::from_original(head, original, execution).as_ref() == Ok(v.as_ref())
        }
        (OriginalTaskSource::LanceRetainedFile { input, target }, None, Some(_)) =>
            target.as_ref() == &head.source && file_digest(head, a, execution).as_ref() == Ok(input),
        (OriginalTaskSource::Lance(_) | OriginalTaskSource::LanceGenesis(_), None, None) => true,
        _ => false,
    }
}
