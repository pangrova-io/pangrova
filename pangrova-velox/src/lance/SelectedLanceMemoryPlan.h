#pragma once

#include <algorithm>
#include <cstdint>
#include <stdexcept>

namespace pangrova::lance {

// The selected SDK has bounded per-cursor metadata/decode windows outside
// Velox's allocator. Partition the one pre-existing task limit, rather than
// adding those windows to the full original Velox grant.
struct SelectedLanceMemoryPlan final {
  uint32_t slots;
  uint64_t metadataBytes;
  uint64_t decodedBytes;
  int64_t veloxBytes;

  static SelectedLanceMemoryPlan fromOriginalGrant(int64_t bytes, uint32_t admittedSlots) {
    if (bytes <= 0 || admittedSlots == 0) {
      throw std::invalid_argument("Selected Lance task requires its original memory and driver grants");
    }
    // Original bounded metadata planning and SDK decoded batch ceilings.
    constexpr uint64_t maxMetadata = 8 * 1024 * 1024;
    constexpr uint64_t maxDecoded = 64 * 1024 * 1024;
    const auto slotBytes = std::min((static_cast<uint64_t>(bytes) / 2) / admittedSlots,
                                    maxMetadata + maxDecoded);
    if (slotBytes < 2) throw std::invalid_argument("Selected Lance task cannot fund its original cursor cohort");
    const auto metadata = std::min(maxMetadata, slotBytes / 2);
    const auto decoded = std::min(maxDecoded, slotBytes - metadata);
    return {admittedSlots, metadata, decoded,
        bytes - static_cast<int64_t>((metadata + decoded) * admittedSlots)};
  }
  uint64_t sdkWindowBytes() const noexcept { return (metadataBytes + decodedBytes) * slots; }
};

}  // namespace pangrova::lance
