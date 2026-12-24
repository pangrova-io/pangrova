#pragma once

#include "pangrova/protocol/v2/runtime.pb.h"
#include <algorithm>

namespace pangrova::lance::closure_profile {

// Explicit extent evidence belongs only to a separately qualified original
// consumer. A legacy complete membership digest cannot be an extent root.
inline bool legacy(const protocol::v2::AcceptedSourceSnapshotRef& value) {
  return value.closure_profile() == protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_LEGACY;
}

inline bool legacy(const protocol::v2::LancePartitionReadReceipts& value) {
  return value.closure_profile() == protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_LEGACY &&
      !value.has_extent_root() && !value.has_extent_pack() && value.member_proofs_size() == 0 &&
      value.extent_role_sha256().empty();
}

inline bool legacy(const protocol::v2::LanceBlobSelection& value) {
  return legacy(value.accepted_snapshot()) &&
      value.closure_profile() == protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_LEGACY &&
      !value.has_extent_root() && !value.has_extent_pack() && value.member_proofs_size() == 0 &&
      value.extent_role_sha256().empty();
}

// Only the explicit original typed Blob read may use this structural
// envelope; Rust independently verifies every exact member proof before I/O.
inline bool extentSelection(const protocol::v2::LanceBlobSelection& value) {
  using namespace protocol::v2;
  return value.has_accepted_snapshot() &&
      value.accepted_snapshot().closure_profile() == LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK &&
      value.closure_profile() == LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK &&
      value.has_extent_root() && value.has_extent_pack() && value.extent_role_sha256().size() == 32 &&
      !value.has_complete_membership_sha256() && value.complete_data_objects() == 0 &&
      value.descriptor_objects_size() > 0 && value.descriptor_objects_size() <= 3 &&
      value.member_proofs_size() == value.descriptor_objects_size() &&
      value.extent_root().version() == value.accepted_snapshot().version() &&
      value.extent_root().has_blob_field_id() && value.extent_root().blob_field_id() == value.field_id();
}
inline bool legacy(const protocol::v2::LanceBlobAppendBase& value) {
  return legacy(value.snapshot()) && legacy(value.receipts()) &&
      value.closure_profile() == protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_LEGACY &&
      !value.has_extent_root() && !value.has_extent_pack() && value.legacy_origins_size() == 0;
}

inline bool legacy(const protocol::v2::LanceBlobStageInputRequest& value) {
  const auto& allocation = value.allocation();
  return value.closure_profile() == protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_LEGACY &&
      !value.has_create_reservation() && (!value.has_append_base() || legacy(value.append_base())) &&
      (!allocation.has_retained_media() || (legacy(allocation.retained_media().selection()) &&
       !allocation.retained_media().has_payload_member_proof())) &&
      (!allocation.has_retained_file() || legacy(allocation.retained_file().source_snapshot()));
}

// The FILE source remains the independently held original ordinary source; only
// the destination is a typed APPEND. The original Arrow writer materializes its
// verified local bytes; this structural check never grants a source read.
inline bool extentRetainedFile(const protocol::v2::OriginalArrowRetainedFileInput& file,
    const protocol::v2::LanceBlobAppendBase& destination, const std::string& tenant,
    const std::string& execution) {
  using namespace protocol::v2;
  const auto& source = file.source_snapshot();
  const auto& target = destination.snapshot();
  const auto& revision = file.revision();
  return file.GetReflection()->GetUnknownFields(file).empty() && destination.has_snapshot() &&
      destination.closure_profile() == LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK &&
      target.closure_profile() == LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK &&
      destination.has_extent_root() && destination.has_extent_pack() &&
      file.has_source_snapshot() && legacy(source) && source.version() > 0 &&
      source.dataset_uri().starts_with("s3://") && target.dataset_uri().starts_with("s3://") &&
      !source.table_id().empty() && !target.table_id().empty() && source.table_id() != target.table_id() &&
      source.dataset_uri() != target.dataset_uri() && !tenant.empty() && source.tenant_id() == tenant &&
      target.tenant_id() == tenant && source.exact_revision_scope_sha256().size() == 32 &&
      file.has_revision() && revision.provider() == ExactObjectRevisionRef::PROVIDER_S3 &&
      revision.scope_sha256().size() == 32 && !revision.object_key().empty() && revision.has_size_bytes() &&
      revision.size_bytes() > 0 && revision.size_bytes() <= 8ULL * 1024 * 1024 &&
      !revision.version_id().empty() && revision.version_id() != "null" &&
      !execution.empty() && file.execution_id() == execution && file.source_hold_id() == "stage-file-read:" + execution &&
      !file.file_publication_id().empty() && file.exact_locator().starts_with("pangrova-blob://exact/") &&
      !file.mime_type().empty() && !file.source_schema().empty() && !file.source_table().empty() &&
      !file.source_column().empty() && !file.destination_column().empty() &&
      file.content_sha256().algorithm() == Checksum::ALGORITHM_SHA256 && file.content_sha256().digest().size() == 32;
}

inline bool extentStageFile(const protocol::v2::LanceBlobStageInputRequest& value) {
  return !value.allocation().has_retained_file() ||
      (value.has_append_base() && value.rows() == 1 && value.winners_size() == 1 && value.allocation().maximum_rows() == 1 &&
       !value.allocation().has_retained_media() && extentRetainedFile(value.allocation().retained_file(),
          value.append_base(), value.append_base().snapshot().tenant_id(), value.winners(0).task_attempt().query_or_job_id()));
}

inline bool extentObserverFile(const protocol::v2::LanceBlobCandidateObserveRequest& value) {
  const auto& selection = value.selection();
  const auto& stage = value.stage();
  const auto& base = selection.append_base();
  return !selection.has_retained_file() ||
      (selection.has_append_base() && stage.has_extent_successor_witness() && !selection.has_retained_media() &&
       selection.inventory().rows() > base.rows() &&
       selection.inventory().rows() - base.rows() == 1 && base.snapshot().dataset_uri() == stage.dataset_uri() &&
       extentRetainedFile(selection.retained_file(), base, stage.security().tenant_id(), stage.execution_id()));
}

// Explicit first conversion retains the original complete legacy parent and
// its actual creating-member provenance. Other P2 parents stay closed here.
inline bool firstExtentMigration(const protocol::v2::LanceBlobStageInputRequest& value) {
  if (value.closure_profile() != protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK ||
      !value.has_append_base() || value.has_create_reservation() || value.allocation().has_retained_media() ||
      value.allocation().has_retained_file()) return false;
  auto parent = value.append_base();
  if (parent.legacy_origins_size() == 0 ||
      parent.legacy_origins_size() != parent.receipts().objects_size()) return false;
  parent.clear_legacy_origins();
  return legacy(parent);
}

inline bool successorParent(const protocol::v2::LanceBlobAppendBase& value) {
  using namespace protocol::v2;
  const auto& receipts = value.receipts();
  return value.closure_profile() == LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK &&
      value.has_snapshot() && value.snapshot().closure_profile() == LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK &&
      value.has_extent_root() && value.has_extent_pack() && value.has_receipts() && receipts.has_manifest() &&
      receipts.closure_profile() == LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK &&
      receipts.objects_size() == 0 && receipts.member_proofs_size() == 0 && receipts.extent_role_sha256().empty() &&
      !receipts.has_selected_membership_sha256() && !receipts.has_complete_membership_sha256() &&
      receipts.complete_data_objects() == 0 && !receipts.has_extent_root() && !receipts.has_extent_pack() &&
      receipts.physical_projection_size() == 0 && value.rows() > 0 && value.rows() < (1ULL << 32) &&
      value.has_blob_field_id() && value.blob_field_id() >= 0 && value.semantic_schema_sha256().size() == 32 &&
      value.rows() == value.extent_root().rows() && value.blob_field_id() == value.extent_root().blob_field_id() &&
      value.legacy_origins_size() == 0 && !value.has_segment_manifest() && !value.has_field_tree_seal() &&
      !value.has_field_segment_seal() && value.field_rows_sha256().empty();
}

inline bool successorWitness(const protocol::v2::LanceBlobAppendBase& base,
    const protocol::v2::LanceBlobExtentSuccessorWitness& value) {
  return successorParent(base) && value.tail_receipts_size() <= 512 &&
      value.tail_receipts_size() == value.tail_proofs_size() && value.ancestors_size() <= 128 &&
      (base.rows() % 256 == 0) == (value.tail_receipts_size() == 0) &&
      value.ByteSizeLong() <= 16ULL * 1024 * 1024;
}

// Same accepted table/source and detached MEDIA proof; the Rust original
// owner independently verifies the committed member and reselects the SDK cell.
inline bool extentRetainedMedia(const protocol::v2::OriginalArrowRetainedMediaInput& media,
    const protocol::v2::AcceptedSourceSnapshotRef& parent, const std::string& execution) {
  using namespace protocol::v2;
  const auto& selection = media.selection();
  const auto& plan = media.original_plan();
  const auto& descriptor = plan.blob_descriptor();
  if (!media.GetReflection()->GetUnknownFields(media).empty() || !extentSelection(selection) ||
      selection.accepted_snapshot().SerializeAsString() != parent.SerializeAsString() ||
      (!parent.dataset_uri().starts_with("s3://") && !parent.dataset_uri().starts_with("oss://")) ||
      (media.external_reference() && (!parent.dataset_uri().starts_with("s3://") ||
       descriptor.placement() != LANCE_BLOB_PLACEMENT_MANAGED)) ||
      !media.has_payload() ||
      !media.has_original_plan() || !plan.sdk_joined() || plan.is_null() || !plan.has_blob_descriptor() ||
      descriptor.has_base_id() ||
      descriptor.relative_path() != media.payload().relative_path() ||
      media.range_length() == 0 || media.range_length() > 64ULL * 1024 * 1024 - 64 * 1024 ||
      media.range_offset() > descriptor.length() || media.range_length() > descriptor.length() - media.range_offset() ||
      execution.empty() || media.execution_id() != execution ||
      media.source_hold_id() != "original-blob-write:" + execution + ":generation:0:attempt:retained-media" ||
      media.destination_column().empty() || media.destination_column() != selection.field_name() ||
      media.range_sha256().algorithm() != Checksum::ALGORITHM_SHA256 || media.range_sha256().digest().size() != 32) {
    return false;
  }
  for (const auto& proof : selection.member_proofs()) {
    if (proof.role() != 3) return false;
  }
  const auto sameCarrier = std::find_if(selection.descriptor_objects().begin(), selection.descriptor_objects().end(),
      [&](const auto& receipt) { return receipt.relative_path() == media.payload().relative_path(); });
  if (descriptor.placement() == LANCE_BLOB_PLACEMENT_INLINE) {
    return !media.has_payload_member_proof() && media.payload().relative_path().starts_with("data/") &&
        sameCarrier != selection.descriptor_objects().end() &&
        sameCarrier->SerializeAsString() == media.payload().SerializeAsString();
  }
  return descriptor.placement() == LANCE_BLOB_PLACEMENT_MANAGED &&
      media.has_payload_member_proof() && media.payload_member_proof().role() == 4 &&
      media.payload_member_proof().relative_path() == media.payload().relative_path() &&
      media.payload().relative_path().starts_with("_blobs/") && sameCarrier == selection.descriptor_objects().end();
}

inline bool extentRetainedMediaParent(const protocol::v2::OriginalArrowRetainedMediaInput& media,
    const protocol::v2::LanceBlobAppendBase& parent, const std::string& execution) {
  const auto& selection = media.selection();
  return successorParent(parent) && extentRetainedMedia(media, parent.snapshot(), execution) &&
      selection.extent_root().SerializeAsString() == parent.extent_root().SerializeAsString() &&
      selection.extent_pack().SerializeAsString() == parent.extent_pack().SerializeAsString() &&
      selection.manifest().SerializeAsString() == parent.receipts().manifest().SerializeAsString() &&
      selection.field_id() == parent.blob_field_id();
}

inline bool extentStageMedia(const protocol::v2::LanceBlobStageInputRequest& value) {
  return !value.allocation().has_retained_media() ||
      (!value.allocation().has_retained_file() && value.rows() == 1 && value.winners_size() == 1 &&
       value.allocation().maximum_rows() == 1 && extentRetainedMediaParent(value.allocation().retained_media(),
          value.append_base(), value.winners(0).task_attempt().query_or_job_id()));
}

inline bool extentObserverMedia(const protocol::v2::LanceBlobCandidateObserveRequest& value) {
  const auto& selection = value.selection();
  const auto& stage = value.stage();
  const auto& parent = selection.append_base();
  return !selection.has_retained_media() ||
      (!selection.has_retained_file() && stage.has_extent_successor_witness() &&
       selection.inventory().rows() > parent.rows() && selection.inventory().rows() - parent.rows() == 1 &&
       parent.snapshot().dataset_uri() == stage.dataset_uri() &&
       parent.snapshot().tenant_id() == stage.security().tenant_id() &&
       extentRetainedMediaParent(selection.retained_media(), parent, stage.execution_id()));
}

inline bool extentSuccessor(const protocol::v2::LanceBlobStageInputRequest& value) {
  return value.closure_profile() == protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK &&
      value.has_append_base() && !value.has_create_reservation() && successorParent(value.append_base()) &&
      extentStageMedia(value) && extentStageFile(value);
}

inline bool createReservation(const protocol::v2::SourcePublicationReservation& value) {
  return value.GetReflection()->GetUnknownFields(value).empty() && !value.has_base_snapshot() &&
      !value.table_id().empty() && value.table_generation() > 0 && !value.tenant_id().empty() &&
      !value.manifest_relative_path().empty() && value.exact_revision_scope_sha256().size() == 32;
}

inline bool extentCreate(const protocol::v2::LanceBlobStageInputRequest& value) {
  return value.closure_profile() == protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK &&
      value.has_create_reservation() && createReservation(value.create_reservation()) && !value.has_append_base() &&
      value.has_allocation() && !value.allocation().has_retained_media() && !value.allocation().has_retained_file() &&
      value.rows() > 0 && value.rows() <= 4096 && value.winners_size() > 0;
}

inline bool legacy(const protocol::v2::LanceBlobStageControlRequest& value) {
  return value.closure_profile() == protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_LEGACY &&
      !value.has_extent_finalize() && !value.has_extent_successor_witness() && (!value.has_input() || legacy(value.input()));
}

inline bool legacy(const protocol::v2::LanceBlobStageInventory& value) {
  if (value.closure_profile() != protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_LEGACY ||
      value.has_producer_extent_root() || !value.producer_extent_row_root_sha256().empty() ||
      !value.original_initial_inventory_sha256().empty() || !value.verified_prefix_receipts_sha256().empty()) {
    return false;
  }
  for (const auto& member : value.members()) {
    if (member.role() == protocol::v2::LanceBlobStageInventory::Member::EXTENT_PACK) {
      return false;
    }
  }
  return true;
}

inline bool legacy(const protocol::v2::LanceBlobCandidateObserveRequest& value) {
  const auto& selection = value.selection();
  return legacy(value.stage()) && legacy(selection.inventory()) &&
      selection.closure_profile() == protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_LEGACY &&
      !selection.has_create_reservation() && !selection.has_extent_pack() && (!selection.has_append_base() || legacy(selection.append_base())) &&
      (!selection.has_retained_media() || (legacy(selection.retained_media().selection()) &&
       !selection.retained_media().has_payload_member_proof())) &&
      (!selection.has_retained_file() || legacy(selection.retained_file().source_snapshot()));
}

inline bool firstExtentObserver(const protocol::v2::LanceBlobCandidateObserveRequest& value) {
  const auto& stage = value.stage();
  const auto& selection = value.selection();
  const auto& inventory = selection.inventory();
  if (stage.closure_profile() != protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK ||
      selection.closure_profile() != stage.closure_profile() || inventory.closure_profile() != stage.closure_profile() ||
      stage.has_input() || stage.has_extent_finalize() || stage.has_extent_successor_witness() ||
      !selection.has_append_base() || selection.has_create_reservation() ||
      !selection.has_extent_pack() || selection.has_segment_manifest() || selection.has_retained_media() ||
      selection.has_retained_file() || !inventory.has_producer_extent_root() ||
      inventory.members_size() < 4 || inventory.members_size() > 259 ||
      inventory.members(inventory.members_size() - 1).role() != protocol::v2::LanceBlobStageInventory::Member::EXTENT_PACK) {
    return false;
  }
  auto parent = selection.append_base();
  if (parent.legacy_origins_size() == 0 || parent.legacy_origins_size() != parent.receipts().objects_size()) return false;
  parent.clear_legacy_origins();
  return legacy(parent);
}

inline bool extentSuccessorObserver(const protocol::v2::LanceBlobCandidateObserveRequest& value) {
  const auto& stage = value.stage();
  const auto& selection = value.selection();
  const auto& inventory = selection.inventory();
  const auto& base = selection.append_base();
  return stage.closure_profile() == protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK &&
      selection.closure_profile() == stage.closure_profile() && inventory.closure_profile() == stage.closure_profile() &&
      !stage.has_input() && !stage.has_extent_finalize() && stage.has_extent_successor_witness() &&
      selection.has_append_base() && !selection.has_create_reservation() && successorWitness(base, stage.extent_successor_witness()) &&
      selection.has_extent_pack() && !selection.has_segment_manifest() && extentObserverMedia(value) &&
      extentObserverFile(value) && inventory.has_producer_extent_root() &&
      inventory.producer_extent_root().parent_pack_sha256() == base.extent_root().pack_sha256() &&
      inventory.rows() > base.rows() && inventory.rows() <= (1ULL << 32) && inventory.rows() - base.rows() <= 4096 &&
      inventory.members_size() >= 4 && inventory.members_size() <= 259 &&
      inventory.members(inventory.members_size() - 1).role() == protocol::v2::LanceBlobStageInventory::Member::EXTENT_PACK;
}

inline bool extentCreateObserver(const protocol::v2::LanceBlobCandidateObserveRequest& value) {
  const auto& stage = value.stage();
  const auto& selection = value.selection();
  const auto& inventory = selection.inventory();
  const auto& reservation = selection.create_reservation();
  return stage.closure_profile() == protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK &&
      selection.closure_profile() == stage.closure_profile() && inventory.closure_profile() == stage.closure_profile() &&
      !stage.has_input() && !stage.has_extent_finalize() && !stage.has_extent_successor_witness() &&
      selection.has_create_reservation() && createReservation(reservation) && !selection.has_append_base() &&
      reservation.tenant_id() == stage.security().tenant_id() &&
      reservation.exact_revision_scope_sha256() == stage.exact_revision_scope_sha256() &&
      selection.has_manifest() && selection.manifest().relative_path() == reservation.manifest_relative_path() &&
      selection.has_extent_pack() && !selection.has_segment_manifest() && !selection.has_retained_media() &&
      !selection.has_retained_file() && inventory.has_producer_extent_root() && inventory.version() == 1 &&
      inventory.producer_extent_root().version() == 1 && inventory.producer_extent_root().rows() == inventory.rows() &&
      inventory.producer_extent_root().source_scope_sha256().size() == 32 &&
      inventory.producer_extent_root().parent_pack_sha256().empty() && !inventory.has_producer_segment_seal() &&
      !inventory.has_producer_tree_seal() && inventory.rows() > 0 && inventory.rows() <= 4096 && inventory.members_size() >= 4 && inventory.members_size() <= 259 &&
      inventory.members(inventory.members_size() - 1).role() == protocol::v2::LanceBlobStageInventory::Member::EXTENT_PACK;
}

// Exact scalar partition proof. Java's original Worker admission verifies the
// already signed extent role before constructing the ordinary Native source
// binding; Rust independently checks immutable sparse membership before I/O.
inline bool extentScalarPartition(const protocol::v2::ScanPartitionDetail& value, bool selected) {
  using namespace protocol::v2;
  const auto& accepted = value.accepted_snapshot();
  const auto& receipts = value.exact_read_receipts();
  if (!value.has_accepted_snapshot() || value.has_external_lance() || !value.has_exact_read_receipts() ||
      accepted.closure_profile() != LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK ||
      receipts.closure_profile() != accepted.closure_profile() || receipts.extent_role_sha256().size() != 32 ||
      !receipts.has_extent_root() || !receipts.has_extent_pack() || !receipts.has_manifest() ||
      receipts.has_complete_membership_sha256() || receipts.complete_data_objects() != 0 ||
      receipts.extent_root().version() != accepted.version() || receipts.extent_root().rows() == 0 ||
      receipts.extent_root().rows() > (1ULL << 32) || value.physical_rows() > receipts.extent_root().rows() ||
      receipts.extent_root().pack_sha256().size() != 32 ||
      receipts.manifest().relative_path() != accepted.manifest_relative_path()) return false;
  if (!selected) return receipts.objects_size() == 0 && receipts.member_proofs_size() == 0 &&
      receipts.physical_projection_size() == 0 && !receipts.has_selected_membership_sha256();
  if (receipts.objects_size() > 256 || receipts.member_proofs_size() != receipts.objects_size() ||
      receipts.physical_projection_size() == 0 || receipts.physical_projection_size() > 256 ||
      !receipts.has_selected_membership_sha256()) return false;
  for (const auto& name : receipts.physical_projection()) {
    if (name.empty() || name.starts_with("$")) return false;
  }
  for (int i = 0; i < receipts.objects_size(); ++i) {
    if (receipts.member_proofs(i).role() != 3 || !receipts.objects(i).relative_path().starts_with("data/") ||
        receipts.member_proofs(i).relative_path() != receipts.objects(i).relative_path()) return false;
  }
  return true;
}

inline bool legacy(const protocol::v2::ScanPartitionDetail& value) {
  return (!value.has_accepted_snapshot() || legacy(value.accepted_snapshot())) &&
      (!value.has_exact_read_receipts() || legacy(value.exact_read_receipts()));
}

} // namespace pangrova::lance::closure_profile
