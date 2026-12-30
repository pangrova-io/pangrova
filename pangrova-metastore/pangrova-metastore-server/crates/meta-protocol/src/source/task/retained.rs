//! A single same-parent retained-media input, not a general read authorization.
use super::*;
use meta_capability::original_v2::pangrova::protocol::v2::{
    LanceWriteBinding, OriginalArrowRetainedMediaInput, RuntimeCommandResponse,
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
pub(super) fn matches_original(
    source: &OriginalTaskSource,
    head: &SourceHead,
    original: &LanceWriteBinding,
    execution: &str,
) -> bool {
    let media = original
        .original_input_allocation
        .as_ref()
        .and_then(|a| a.retained_media.as_ref());
    match (source, media) {
        (OriginalTaskSource::LanceRetainedMedia(v), Some(_)) => {
            Media::from_original(head, original, execution).as_ref() == Ok(v.as_ref())
        }
        (OriginalTaskSource::LanceRetainedMedia(_), _) | (_, Some(_)) => false,
        _ => true,
    }
}
