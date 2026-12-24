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
      !value.has_extent_root() && !value.has_extent_pack();
}

inline bool legacy(const protocol::v2::LanceBlobStageInputRequest& value) {
  const auto& allocation = value.allocation();
  return value.closure_profile() == protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_LEGACY &&
      (!value.has_append_base() || legacy(value.append_base())) &&
      (!allocation.has_retained_media() || legacy(allocation.retained_media().selection())) &&
      (!allocation.has_retained_file() || legacy(allocation.retained_file().source_snapshot()));
}

inline bool legacy(const protocol::v2::LanceBlobStageControlRequest& value) {
  return value.closure_profile() == protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_LEGACY &&
      (!value.has_input() || legacy(value.input()));
}

inline bool legacy(const protocol::v2::LanceBlobStageInventory& value) {
  if (value.closure_profile() != protocol::v2::LANCE_SOURCE_CLOSURE_PROFILE_LEGACY ||
      value.has_producer_extent_root()) {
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

inline bool legacy(const protocol::v2::ScanPartitionDetail& value) {
  return (!value.has_accepted_snapshot() || legacy(value.accepted_snapshot())) &&
      (!value.has_exact_read_receipts() || legacy(value.exact_read_receipts()));
}

} // namespace pangrova::lance::closure_profile
