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
inline bool requiresExactSourceReader(const protocol::v2::DataSplit& split) {
  return hasPaimonExactMembers(split) || split.has_iceberg_exact_table_root() || split.has_paimon_exact_table_root() ||
      requiresExactSourceReader(split.has_exact_source_revision(), split.split_id());
}

}  // namespace pangrova::split
