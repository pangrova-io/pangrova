//! Producer retirement and independent observation of the selected original candidate.
use super::{
    CurrentStageWorker, MAX_OBJECT_BYTES, OriginalStageIssue,
    inventory::{
        MemberRole, OriginalStageMember, OriginalStageTerminal, SlotState, VerifiedInitial,
        encode_original_receipt, verified_prefix_digest,
    },
    nonzero,
};
use super::{MAX_PREFIX, StageWorker, inventory::OriginalStageSlot, u32_len};
use crate::{index::Hash, storage::CodecError};
use crate::{
    object::ImmutableObjectRef,
    source::prepare::{OriginalPublicationAllocation, OriginalQualifiedStageSeal},
    source::publication::{self as source, NativeAcceptedRoot},
};
use prost::Message;
use sha2::{Digest, Sha256};

/// Retirement must be positive physical producer drain of exact original
/// invocation; unknown response cannot authorize observer or accepted root.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalStageRetirement {
    pub producer: StageWorker,
    pub invocation_id: String,
    pub stage_request_sha256: Hash,
    pub response_sha256: Hash,
}

impl OriginalStageRetirement {
    pub fn from_original_response(
        a: &OriginalPublicationAllocation,
        issue: &OriginalStageIssue,
        current: &CurrentStageWorker<'_>,
        raw: &[u8],
    ) -> Result<Self, CodecError> {
        use meta_capability::original_v2::pangrova::protocol::v2::LanceBlobStageControlResult;
        current.require(&issue.producer, a, false)?;
        if current.selected_signed_source_release.acceptance_sha256 != issue.signed_release_sha256
            || raw.is_empty()
            || raw.len() > 1024
        {
            return Err(CodecError::Inconsistent);
        }
        let v = LanceBlobStageControlResult::decode(raw).map_err(|_| CodecError::NonCanonical)?;
        if v.encode_to_vec() != raw
            || v.state != 3
            || v.inventory.is_some()
            || v.invocation_id != issue.invocation_id
            || v.request_sha256 != issue.request_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(Self {
            producer: issue.producer.clone(),
            invocation_id: issue.invocation_id.clone(),
            stage_request_sha256: issue.request_sha256,
            response_sha256: Sha256::digest(raw).into(),
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalObserverIssue {
    pub observer: StageWorker,
    pub invocation_id: String,
    pub request_sha256: Hash,
    pub selection_sha256: Hash,
    pub selection_frame: Option<Box<ImmutableObjectRef>>,
}

pub fn stage_verified_objects(
    a: &OriginalPublicationAllocation,
    initial: &VerifiedInitial,
    terminal: &OriginalStageTerminal,
    slots: &[OriginalStageSlot],
) -> Result<(ImmutableObjectRef, ImmutableObjectRef, Hash), CodecError> {
    if slots.len() != usize::from(initial.count) + 1
        || verified_prefix_digest(a, initial, &slots[..slots.len() - 1])?
            != terminal.verified_prefix_sha256
    {
        return Err(CodecError::Inconsistent);
    }
    let mut manifest = None;
    let mut pack = None;
    let mut h = Sha256::new();
    h.update(b"PANGROVA-META-ORIGINAL-STAGE-VERIFIED-OBJECTS-V17\0");
    for (idx, slot) in slots.iter().enumerate() {
        if slot.fingerprint != a.fingerprint
            || slot.ordinal as usize != idx
            || slot.target != slot.member.target(a)?
        {
            return Err(CodecError::Inconsistent);
        }
        let SlotState::Verified { revision, .. } = &slot.state else {
            return Err(CodecError::Inconsistent);
        };
        slot.target.require_matches(revision, MAX_OBJECT_BYTES)?;
        let canonical_original_receipt = encode_original_receipt(&slot.member, revision)?;
        match slot.member.role {
            MemberRole::Manifest => manifest = Some(revision.clone()),
            MemberRole::ExtentPack if slot.member == terminal.pack && idx == slots.len() - 1 => {
                pack = Some(revision.clone())
            }
            _ => {}
        }
        h.update(u32_len(canonical_original_receipt.len())?);
        h.update(canonical_original_receipt);
    }
    Ok((
        manifest.ok_or(CodecError::Inconsistent)?,
        pack.ok_or(CodecError::Inconsistent)?,
        h.finalize().into(),
    ))
}

pub fn issue_observer(
    a: &OriginalPublicationAllocation,
    issue: &OriginalStageIssue,
    initial: &VerifiedInitial,
    terminal: &OriginalStageTerminal,
    slots: &[OriginalStageSlot],
    retirement: &OriginalStageRetirement,
    observer: &OriginalObserverIssue,
    current: &CurrentStageWorker<'_>,
) -> Result<(), CodecError> {
    current.require(&observer.observer, a, true)?;
    if current.selected_signed_source_release.acceptance_sha256 != issue.signed_release_sha256 {
        return Err(CodecError::Inconsistent);
    }
    nonzero(&observer.request_sha256)?;
    nonzero(&observer.selection_sha256)?;
    nonzero(&retirement.response_sha256)?;
    if retirement.producer != issue.producer
        || retirement.invocation_id != issue.invocation_id
        || retirement.stage_request_sha256 != issue.request_sha256
        || observer.observer.fence.identity == issue.producer.fence.identity
        || observer.observer.certificate_sha256 == issue.producer.certificate_sha256
        || observer.invocation_id.is_empty()
        || observer.invocation_id == issue.invocation_id
    {
        return Err(CodecError::Inconsistent);
    }
    stage_verified_objects(a, initial, terminal, slots)?;
    Ok(())
}

pub fn original_observation_digest(
    a: &OriginalPublicationAllocation,
    observer: &OriginalObserverIssue,
    candidate: &NativeAcceptedRoot,
    terminal: &OriginalStageTerminal,
    raw: &[u8],
) -> Result<Hash, CodecError> {
    use meta_capability::original_v2::pangrova::protocol::v2::LanceBlobCandidateObserveResult;
    if raw.is_empty() || raw.len() > 1024 {
        return Err(CodecError::Bounds);
    }
    let v = LanceBlobCandidateObserveResult::decode(raw).map_err(|_| CodecError::NonCanonical)?;
    if v.encode_to_vec() != raw {
        return Err(CodecError::NonCanonical);
    }
    let invocation = v
        .original_observer
        .as_ref()
        .ok_or(CodecError::Inconsistent)?;
    let worker = invocation
        .target_worker
        .as_ref()
        .ok_or(CodecError::Inconsistent)?;
    let stored = &observer.observer.fence.identity;
    if invocation.invocation_id != observer.invocation_id
        || invocation.request_sha256 != observer.request_sha256
        || worker.admission_domain_id != stored.admission_domain_id
        || worker.incarnation_id != stored.incarnation_id
        || v.selection_sha256 != observer.selection_sha256
        || v.inventory_sha256 != terminal.terminal_inventory_sha256
        || v.physical_schema_sha256 != a.base_schema_sha256
        || v.semantic_schema_sha256 != candidate.semantic_schema_sha256
        || v.rows != candidate.rows
        || !v.sdk_joined
        || v.closure_profile != 2
        || v.field_rows.len() != 1
    {
        return Err(CodecError::Inconsistent);
    }
    let row = &v.field_rows[0];
    let root = row.extent_root.as_ref().ok_or(CodecError::Inconsistent)?;
    if row.field_id != Some(candidate.blob_field_id as i32)
        || !row.rows_sha256.is_empty()
        || row.segment_seal.is_some()
        || row.tree_seal.is_some()
        || root.format_version != 1
        || root.source_scope_sha256 != a.source.stable_scope(&a.base_schema_sha256)?
        || root.publication_intent_sha256 != a.fingerprint
        || root.version != candidate.version
        || root.rows != candidate.rows
        || root.data_objects != candidate.extent_member_count
        || root.data_bytes != candidate.extent_data_bytes
        || root.blob_field_id != Some(candidate.blob_field_id as i32)
        || root.row_root_sha256 != candidate.extent_row_root_sha256
        || root.member_root_sha256 != candidate.extent_root_sha256
        || root.pack_index_sha256 != candidate.pack_index_sha256
        || root.pack_index_bytes != candidate.pack_index_bytes
        || root.pack_bytes != candidate.extent_pack.size_bytes as u64
        || root.pack_sha256 != candidate.extent_pack.content_sha256
        || root.parent_pack_sha256.as_slice()
            != a.base_pack_sha256
                .as_ref()
                .map_or(&[][..], |h| h.as_slice())
    {
        return Err(CodecError::Inconsistent);
    }
    Ok(Sha256::digest(raw).into())
}

/// Exact original SourceObjectPage.digest of only the bounded newly closed
/// native roster, SOURCE purpose without embedded provider version. The
/// independently verified immutable receipt roster is bound separately.
pub fn original_prepared_object_digest(slots: &[OriginalStageSlot]) -> Result<Hash, CodecError> {
    if slots.len() < 4 || slots.len() > MAX_PREFIX + 1 {
        return Err(CodecError::Bounds);
    }
    let mut members = slots.iter().map(|s| &s.member).collect::<Vec<_>>();
    members.sort_unstable_by(|a, b| a.relative_path.as_bytes().cmp(b.relative_path.as_bytes()));
    if members
        .windows(2)
        .any(|v| v[0].relative_path == v[1].relative_path)
    {
        return Err(CodecError::Inconsistent);
    }
    let mut h = Sha256::new();
    for m in members {
        h.update(u32_len(m.relative_path.len())?);
        h.update(m.relative_path.as_bytes());
        h.update(m.bytes.to_be_bytes());
        h.update(1u32.to_be_bytes());
    }
    Ok(h.finalize().into())
}

pub fn observe_candidate(
    a: &OriginalPublicationAllocation,
    issue: &OriginalStageIssue,
    initial: &VerifiedInitial,
    terminal: &OriginalStageTerminal,
    slots: &[OriginalStageSlot],
    retirement: &OriginalStageRetirement,
    observer: &OriginalObserverIssue,
    current: &CurrentStageWorker<'_>,
    original_response: &[u8],
) -> Result<OriginalQualifiedStageSeal, CodecError> {
    current.require(&observer.observer, a, false)?;
    if current.selected_signed_source_release.acceptance_sha256 != issue.signed_release_sha256 {
        return Err(CodecError::Inconsistent);
    }
    nonzero(&retirement.response_sha256)?;
    if retirement.producer != issue.producer
        || retirement.invocation_id != issue.invocation_id
        || retirement.stage_request_sha256 != issue.request_sha256
        || observer.observer.fence.identity == issue.producer.fence.identity
        || observer.observer.certificate_sha256 == issue.producer.certificate_sha256
    {
        return Err(CodecError::Inconsistent);
    }
    let (manifest, pack, objects) = stage_verified_objects(a, initial, terminal, slots)?;
    let native_metadata_sha256 = original_prepared_object_digest(slots)?;
    // Candidate is derived from the selected original verified provider refs,
    // immutable allocation and actual terminal root; no caller root/digest.
    let candidate = NativeAcceptedRoot {
        membership_id: a.fingerprint,
        manifest_relative_path: a.manifest_relative_path.clone(),
        manifest,
        extent_pack: pack,
        extent_root_sha256: terminal.member_root_sha256,
        extent_member_count: terminal.cumulative_objects,
        extent_row_root_sha256: terminal.row_root_sha256,
        extent_data_bytes: terminal.cumulative_bytes,
        blob_field_id: initial.original_shape(a)?.0,
        pack_index_sha256: terminal.index_sha256,
        pack_index_bytes: terminal.index_bytes,
        parent_pack_sha256: a.base_pack_sha256,
        version: a.base_version.checked_add(1).ok_or(CodecError::Bounds)?,
        rows: terminal.cumulative_rows,
        schema_sha256: a.base_schema_sha256,
        semantic_schema_sha256: initial.original_shape(a)?.1,
        native_metadata_sha256,
    };
    let observation =
        original_observation_digest(a, observer, &candidate, terminal, original_response)?;
    let mut preparation = Sha256::new();
    preparation.update(b"PANGROVA-META-ORIGINAL-PREPARED-SOURCE-V17\0");
    preparation.update(a.commitment()?);
    preparation.update(candidate.commitment(&a.source)?);
    preparation.update(objects);
    preparation.update(native_metadata_sha256);
    preparation.update(observation);
    let seal = OriginalQualifiedStageSeal {
        allocation_sha256: a.commitment()?,
        source: a.source.clone(),
        execution_id: a.execution_id.clone(),
        fingerprint: a.fingerprint,
        candidate,
        elected_objects_sha256: objects,
        original_preparation_sha256: preparation.finalize().into(),
        original_stage_request_sha256: issue.request_sha256,
        original_verified_retirement_sha256: retirement.response_sha256,
        original_candidate_observation_sha256: observation,
        producer_worker_id: issue.producer.fence.identity.worker_id.clone(),
        observer_worker_id: observer.observer.fence.identity.worker_id.clone(),
        delta_rows: initial.delta_rows,
        delta_data_objects: initial.data_objects,
        delta_data_bytes: initial.data_bytes,
    };
    seal.prepare(a)?;
    Ok(seal)
}

/// Verify the retained original observer selection from actual generated
/// canonical bytes against *all* exact current selected slots, terminal root,
/// original accepted parent and producer retirement, without a second parser.
pub fn verify_original_candidate_selection(
    a: &OriginalPublicationAllocation,
    head: &crate::source::publication::SourceHead,
    selected_catalog: &crate::source::catalog::CatalogDescriptor,
    original_input: Option<&crate::source::task::OriginalTaskSource>,
    issue: &OriginalStageIssue,
    initial: &VerifiedInitial,
    terminal: &OriginalStageTerminal,
    slots: &[OriginalStageSlot],
    retirement: &OriginalStageRetirement,
    observer: &OriginalObserverIssue,
    raw: &[u8],
) -> Result<(), CodecError> {
    use meta_capability::original_v2::pangrova::protocol::v2::LanceBlobCandidateSelection;
    if raw.is_empty() || raw.len() > 400 * 1024 {
        return Err(CodecError::Bounds);
    }
    use crate::source::task::OriginalTaskSource;
    let v = LanceBlobCandidateSelection::decode(raw).map_err(|_| CodecError::NonCanonical)?;
    let raw_digest: Hash = Sha256::digest(raw).into();
    if v.encode_to_vec() != raw
        || raw_digest != observer.selection_sha256
        || v.closure_profile != 2
        || match (original_input, v.retained_media.as_ref(), v.retained_file.as_ref()) {
            (Some(OriginalTaskSource::LanceRetainedMedia(expected)), Some(actual), None) =>
                crate::source::task::retained::Media::from_selection(
                    head, actual, &a.execution_id).as_ref() != Ok(expected.as_ref()),
            (Some(OriginalTaskSource::LanceRetainedFile { input, target }), None, Some(actual)) =>
                target.as_ref() != &head.source || actual.execution_id != a.execution_id
                    || crate::source::task::retained::file_hash(actual) != *input,
            (None | Some(OriginalTaskSource::Lance(_)), None, None) => false,
            _ => true,
        }
        || v.segment_manifest.is_some()
        || v.retirement_response_sha256 != retirement.response_sha256
        || v.metadata_budget_bytes != issue.metadata_bytes
    {
        return Err(CodecError::Inconsistent);
    }
    let inventory = v.inventory.as_ref().ok_or(CodecError::Inconsistent)?;
    if Sha256::digest(inventory.encode_to_vec()).as_slice() != terminal.original_response_sha256 {
        return Err(CodecError::Inconsistent);
    }
    let initial_slots = &slots[..slots.len().checked_sub(1).ok_or(CodecError::Inconsistent)?];
    stage_verified_objects(a, initial, terminal, slots)?;
    let decoded = OriginalStageTerminal::from_original_inventory(
        a,
        issue,
        initial,
        initial_slots,
        &inventory.encode_to_vec(),
    )?;
    if &decoded != terminal {
        return Err(CodecError::Inconsistent);
    }
    let mut manifest = None;
    let mut transaction = None;
    let mut pack = None;
    let mut data = Vec::new();
    for slot in slots {
        let SlotState::Verified { revision, .. } = &slot.state else {
            return Err(CodecError::Inconsistent);
        };
        let encoded = encode_original_receipt(&slot.member, revision)?;
        match slot.member.role {
            MemberRole::Manifest => manifest = Some(encoded),
            MemberRole::Transaction => transaction = Some(encoded),
            MemberRole::ExtentPack => pack = Some(encoded),
            MemberRole::Data | MemberRole::Media => data.push(encoded),
        }
    }
    if v.manifest.as_ref().map(Message::encode_to_vec) != manifest
        || v.transaction.as_ref().map(Message::encode_to_vec) != transaction
        || v.extent_pack.as_ref().map(Message::encode_to_vec) != pack
        || !v.data_and_media.iter().map(Message::encode_to_vec).eq(data)
    {
        return Err(CodecError::Inconsistent);
    }
    require_original_base(
        a,
        head,
        selected_catalog,
        v.append_base.as_ref(),
        v.create_reservation.as_ref(),
    )
}

pub fn require_original_base(
    a: &OriginalPublicationAllocation,
    head: &crate::source::publication::SourceHead,
    selected_catalog: &crate::source::catalog::CatalogDescriptor,
    parent: Option<&meta_capability::original_v2::pangrova::protocol::v2::LanceBlobAppendBase>,
    genesis: Option<
        &meta_capability::original_v2::pangrova::protocol::v2::SourcePublicationReservation,
    >,
) -> Result<(), CodecError> {
    match (parent, genesis, a.base_version) {
        (Some(parent), None, 1..) => {
            require_original_append_base(a, head, selected_catalog, parent)
        }
        (None, Some(create), 0)
            if head.source == a.source
                && head.version == 0
                && head.rows == 0
                && head.head_revision == 1
                && head.accepted.is_none()
                && head.ordinary.is_none()
                && head.schema_sha256 == a.base_schema_sha256
                && create.base_snapshot.is_none()
                && create.table_id == a.source.table_id
                && create.table_generation == a.source.generation
                && create.tenant_id == a.source.table.tenant
                && create.manifest_relative_path == a.manifest_relative_path
                && create.exact_revision_scope_sha256 == a.source.exact_storage_scope_sha256 =>
        {
            Ok(())
        }
        _ => Err(CodecError::Inconsistent),
    }
}

pub fn require_original_append_base(
    a: &OriginalPublicationAllocation,
    head: &crate::source::publication::SourceHead,
    selected_catalog: &crate::source::catalog::CatalogDescriptor,
    parent: &meta_capability::original_v2::pangrova::protocol::v2::LanceBlobAppendBase,
) -> Result<(), CodecError> {
    let accepted = head.accepted.as_ref().ok_or(CodecError::Inconsistent)?;
    let snapshot = parent.snapshot.as_ref().ok_or(CodecError::Inconsistent)?;
    let root = parent
        .extent_root
        .as_ref()
        .ok_or(CodecError::Inconsistent)?;
    if accepted.commitment(&a.source)? != a.base_root_sha256
        || parent.closure_profile != 2
        || parent.rows != a.base_rows
        || parent.blob_field_id != Some(a.blob_field_id.ok_or(CodecError::Inconsistent)? as i32)
        || parent.semantic_schema_sha256
            != a.semantic_schema_sha256.ok_or(CodecError::Inconsistent)?
        || !parent.field_rows_sha256.is_empty()
        || parent.field_segment_seal.is_some()
        || parent.field_tree_seal.is_some()
        || parent.segment_manifest.is_some()
        || !parent.legacy_origins.is_empty()
        || snapshot.closure_profile != 2
        || snapshot.table_id != a.source.table_id
        || snapshot.table_generation != a.source.generation
        || snapshot.tenant_id != a.source.table.tenant
        || snapshot.dataset_uri != a.source.dataset_uri
        || snapshot.version != a.base_version
        || snapshot.membership_id != source::hex(&accepted.membership_id)
        || snapshot.manifest_relative_path != accepted.manifest_relative_path
        || snapshot.size_bytes != accepted.manifest.size_bytes as u64
        || snapshot.exact_revision_scope_sha256 != a.source.exact_storage_scope_sha256
        || snapshot.accepted_origin_catalog_revision != a.source.deployment_revision
        || snapshot.naming_scheme != "V2"
    {
        return Err(CodecError::Inconsistent);
    }
    let checksum_matches =
        |c: Option<&meta_capability::original_v2::pangrova::protocol::v2::Checksum>, sha: &Hash| {
            c.is_some_and(|c| c.algorithm == 1 && c.digest == sha.as_slice())
        };
    if !checksum_matches(
        snapshot.manifest_sha256.as_ref(),
        &accepted.manifest.content_sha256,
    ) || !checksum_matches(
        snapshot.physical_schema_sha256.as_ref(),
        &a.base_schema_sha256,
    ) {
        return Err(CodecError::Inconsistent);
    }
    let catalog = snapshot.catalog.as_ref().ok_or(CodecError::Inconsistent)?;
    if catalog.catalog_name != a.source.table.catalog
        || catalog.catalog_incarnation_id != a.source.deployment_incarnation
        || catalog.catalog_revision != a.source.deployment_revision
        || catalog.connector_provider != "lance"
        || !checksum_matches(
            catalog.configuration_fingerprint.as_ref(),
            &selected_catalog.configuration_fingerprint_sha256,
        )
    {
        return Err(CodecError::Inconsistent);
    }
    if root.format_version != 1
        || root.source_scope_sha256 != a.source.stable_scope(&a.base_schema_sha256)?
        || root.publication_intent_sha256 != accepted.membership_id
        || root.version != a.base_version
        || root.rows != a.base_rows
        || root.data_objects != a.base_data_objects
        || root.data_bytes != a.base_data_bytes
        || root.blob_field_id != Some(a.blob_field_id.ok_or(CodecError::Inconsistent)? as i32)
        || root.row_root_sha256 != accepted.extent_row_root_sha256
        || root.member_root_sha256 != accepted.extent_root_sha256
        || root.pack_index_sha256 != accepted.pack_index_sha256
        || root.pack_index_bytes != accepted.pack_index_bytes
        || root.pack_sha256 != accepted.extent_pack.content_sha256
        || root.pack_bytes != accepted.extent_pack.size_bytes as u64
        || root.parent_pack_sha256
            != accepted
                .parent_pack_sha256
                .map(|h| h.to_vec())
                .unwrap_or_default()
    {
        return Err(CodecError::Inconsistent);
    }
    let parent_pack = OriginalStageMember {
        role: MemberRole::ExtentPack,
        relative_path: format!(
            "_pangrova/blob-extents/{}/{}.bin",
            source::hex(&accepted.membership_id),
            source::hex(&accepted.extent_pack.content_sha256)
        ),
        bytes: accepted.extent_pack.size_bytes as u64,
        sha256: accepted.extent_pack.content_sha256,
    };
    if parent.extent_pack.as_ref().map(Message::encode_to_vec)
        != Some(encode_original_receipt(
            &parent_pack,
            &accepted.extent_pack,
        )?)
    {
        return Err(CodecError::Inconsistent);
    }
    let parent_manifest = OriginalStageMember {
        role: MemberRole::Manifest,
        relative_path: accepted.manifest_relative_path.clone(),
        bytes: accepted.manifest.size_bytes as u64,
        sha256: accepted.manifest.content_sha256,
    };
    let receipts = parent.receipts.as_ref().ok_or(CodecError::Inconsistent)?;
    if receipts.closure_profile != 2
        || receipts.manifest.as_ref().map(Message::encode_to_vec)
            != Some(encode_original_receipt(
                &parent_manifest,
                &accepted.manifest,
            )?)
        || !receipts.objects.is_empty()
        || receipts.selected_membership_sha256.is_some()
        || receipts.complete_data_objects != 0
        || receipts.complete_membership_sha256.is_some()
        || !receipts.physical_projection.is_empty()
        || receipts.extent_root.is_some()
        || receipts.extent_pack.is_some()
        || !receipts.member_proofs.is_empty()
        || !receipts.extent_role_sha256.is_empty()
    {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}
