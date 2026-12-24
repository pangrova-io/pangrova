#pragma once

#include "pangrova/protocol/v2/runtime.pb.h"

namespace pangrova::lance::closure_profile {

// Explicit extent evidence belongs only to a separately qualified original
// consumer. A legacy complete membership digest cannot be an extent root.
inline bool legacy(const protocol::v2::AcceptedSourceSnapshotRef& value) {
  return value.closure_profile() == protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_LEGACY;
}

inline bool legacy(const protocol::v2::LancePartitionReadReceipts& value) {
  return value.closure_profile() == protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_LEGACY &&
      !value.has_extent_root() && !value.has_extent_pack() && value.member_proofs_size() == 0;
}

inline bool legacy(const protocol::v2::LanceBlobSelection& value) {
  return legacy(value.accepted_snapshot()) &&
      value.closure_profile() == protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_LEGACY &&
      !value.has_extent_root() && !value.has_extent_pack() && value.member_proofs_size() == 0;
}

inline bool legacy(const protocol::v2::LanceBlobAppendBase& value) {
  return legacy(value.snapshot()) && legacy(value.receipts()) &&
      value.closure_profile() == protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_LEGACY &&
      !value.has_extent_root() && !value.has_extent_pack() && value.legacy_origins_size() == 0;
}

inline bool legacy(const protocol::v2::LanceBlobStageInputRequest& value) {
  const auto& allocation = value.allocation();
  return value.closure_profile() == protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_LEGACY &&
      (!value.has_append_base() || legacy(value.append_base())) &&
      (!allocation.has_retained_media() || legacy(allocation.retained_media().selection())) &&
      (!allocation.has_retained_file() || legacy(allocation.retained_file().source_snapshot()));
}

// Explicit first conversion retains the original complete legacy parent and
// its actual creating-member provenance. Other P2 parents stay closed here.
inline bool firstExtentMigration(const protocol::v2::LanceBlobStageInputRequest& value) {
  if (value.closure_profile() != protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK ||
      !value.has_append_base() || value.allocation().has_retained_media() ||
      value.allocation().has_retained_file()) return false;
  auto parent = value.append_base();
  if (parent.legacy_origins_size() == 0 ||
      parent.legacy_origins_size() != parent.receipts().objects_size()) return false;
  parent.clear_legacy_origins();
  return legacy(parent);
}

inline bool legacy(const protocol::v2::LanceBlobStageControlRequest& value) {
  return value.closure_profile() == protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_LEGACY &&
      !value.has_extent_finalize() && (!value.has_input() || legacy(value.input()));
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
      !selection.has_extent_pack() && (!selection.has_append_base() || legacy(selection.append_base())) &&
      (!selection.has_retained_media() || legacy(selection.retained_media().selection())) &&
      (!selection.has_retained_file() || legacy(selection.retained_file().source_snapshot()));
}

inline bool firstExtentObserver(const protocol::v2::LanceBlobCandidateObserveRequest& value) {
  const auto& stage = value.stage();
  const auto& selection = value.selection();
  const auto& inventory = selection.inventory();
  if (stage.closure_profile() != protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK ||
      selection.closure_profile() != stage.closure_profile() || inventory.closure_profile() != stage.closure_profile() ||
      stage.has_input() || stage.has_extent_finalize() || !selection.has_append_base() ||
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

inline bool legacy(const protocol::v2::ScanPartitionDetail& value) {
  return (!value.has_accepted_snapshot() || legacy(value.accepted_snapshot())) &&
      (!value.has_exact_read_receipts() || legacy(value.exact_read_receipts()));
}

} // namespace pangrova::lance::closure_profile
