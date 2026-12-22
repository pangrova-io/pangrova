#pragma once

#include <string_view>

#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::split {

// The prefix survives accidental loss of the additive receipt field. Historical
// path-only split identities never use this reserved versioned identity.
inline constexpr std::string_view kExactSourceSplitIdPrefix = "exact-source-v1:";

inline bool requiresExactSourceReader(bool hasReceipt, std::string_view splitId) {
  return hasReceipt || splitId.starts_with(kExactSourceSplitIdPrefix);
}

// Nested immutable members must never degrade to the ambient pathname reader.
inline bool hasPaimonExactMembers(const protocol::v2::DataSplit& split) {
  for (const auto& level : split.file_detail().paimon().lsm_levels()) {
    for (const auto& file : level.files()) {
      if (file.has_exact_revision()) return true;
    }
  }
  return false;
}
inline bool requiresPaimonExactMorReader(const protocol::v2::DataSplit& split) {
  return split.has_paimon_exact_table_root() && split.file_detail().paimon().needs_merge();
}
// The logical MOW shape includes the retained data file and optional dependent vector.
inline bool isPaimonMow(const protocol::v2::DataSplit& split) {
  const auto& paimon = split.file_detail().paimon();
  return split.connector_id() == "paimon" && split.has_file_detail() && split.file_detail().has_paimon() &&
      paimon.read_mode() == protocol::v2::PAIMON_READ_MODE_PRIMARY_KEY &&
      paimon.deletion_vectors_enabled() && !paimon.needs_merge();
}
inline bool hasPaimonExactDeletionVector(const protocol::v2::DataSplit& split) {
  const auto& scan = split.file_detail().physical_file_scan();
  return scan.has_deletion_vector() && scan.deletion_vector().has_exact_revision();
}
inline bool requiresExactSourceReader(const protocol::v2::DataSplit& split) {
  return split.has_external_paimon_read() || hasPaimonExactMembers(split) || hasPaimonExactDeletionVector(split) ||
      split.has_iceberg_exact_table_root() || split.has_paimon_exact_table_root() ||
      requiresExactSourceReader(split.has_exact_source_revision(), split.split_id());
}

}  // namespace pangrova::split
