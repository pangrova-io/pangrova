#pragma once

#include <cstdint>
#include <string_view>

#include "velox/common/base/RuntimeMetrics.h"

namespace pangrova::observability {
// Byte counters emitted on the active Velox operator at the actual conversion.
inline constexpr std::string_view kColumnarReadCopiedBytes = "columnarReadCopiedBytes";
inline constexpr std::string_view kColumnarReadOffsetBytes = "columnarReadOffsetBytes";

// Shared by all task-owned Arrow-to-Velox readers. Offset construction is
// recorded independently from actual copied payload/validity bytes.
inline void recordColumnarReadUsage(uint64_t copiedBytes, uint64_t allocatedOffsetBytes) {
  using facebook::velox::RuntimeCounter;
  if (copiedBytes > 0) {
    facebook::velox::addThreadLocalRuntimeStat(kColumnarReadCopiedBytes,
        RuntimeCounter(static_cast<int64_t>(copiedBytes), RuntimeCounter::Unit::kBytes));
  }
  if (allocatedOffsetBytes > 0) {
    facebook::velox::addThreadLocalRuntimeStat(kColumnarReadOffsetBytes,
        RuntimeCounter(static_cast<int64_t>(allocatedOffsetBytes), RuntimeCounter::Unit::kBytes));
  }
}
}  // namespace pangrova::observability
