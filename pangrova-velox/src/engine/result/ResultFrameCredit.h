#pragma once

#include <algorithm>
#include <cstdint>

namespace pangrova::result {

// Positive frame grants are hard logical-byte ceilings. Actual source and
// conversion allocations also require task-pool resident accounting.
struct ResultFrameCredit final {
  static constexpr int64_t limit(int64_t window, int64_t canonicalMaximum) {
    return std::min(window, canonicalMaximum);
  }

  static constexpr bool fits(int64_t window, int64_t frame) {
    return window > 0 && frame > 0 && frame <= window;
  }

  static constexpr bool available(int64_t window, int64_t retained, int64_t frame) {
    return fits(window, frame) && retained >= 0 && retained <= window && frame <= window - retained;
  }
};

}  // namespace pangrova::result
