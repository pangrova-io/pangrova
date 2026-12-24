#pragma once

#include <cstdint>
#include <limits>
#include <stdexcept>

namespace pangrova::temporal {

/** Derived from the actual task grant and worker-local spill policy, not user SQL. */
struct TemporalTaskResources {
  uint64_t memoryBytes;
  uint64_t spillBytes;
  bool externalPublication;

  void require(uint64_t rows, uint64_t bytes) const {
    constexpr auto signedMax = static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
    if (!externalPublication) {
      throw std::invalid_argument("ASOF V2 requires the original complete externally published Shuffle");
    }
    if (!rows || rows > signedMax || !bytes || bytes > signedMax ||
        !memoryBytes || memoryBytes > signedMax || !spillBytes || spillBytes > signedMax ||
        (bytes > memoryBytes && bytes - memoryBytes > spillBytes)) {
      throw std::invalid_argument("ASOF V2 input exceeds its admitted Native memory and spill grant");
    }
  }
};

}  // namespace pangrova::temporal
