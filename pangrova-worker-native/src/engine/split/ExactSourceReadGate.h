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

inline bool requiresExactSourceReader(const protocol::v2::DataSplit& split) {
  return split.has_iceberg_exact_table_root() || split.has_paimon_exact_table_root() ||
      requiresExactSourceReader(split.has_exact_source_revision(), split.split_id());
}

}  // namespace pangrova::split
