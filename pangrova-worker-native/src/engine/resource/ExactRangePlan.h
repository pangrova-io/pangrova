#pragma once

#include <algorithm>
#include <cstdint>
#include <limits>
#include <stdexcept>

namespace pangrova::resource {

// Shared pure range planning, independent of provider or Velox buffers.
inline constexpr uint64_t kExactReadRangeBytes = 8ULL * 1024 * 1024;

inline uint64_t exactReadAdd(uint64_t first, uint64_t second) {
  if (second > std::numeric_limits<uint64_t>::max() - first) {
    throw std::invalid_argument("Exact source range byte count overflows");
  }
  return first + second;
}
inline void requireExactReadRange(uint64_t size, uint64_t offset, uint64_t count) {
  if (offset > size || count > size - offset) {
    throw std::invalid_argument("Exact source read exceeds the original object length");
  }
}
template <typename Read>
void forEachExactReadRange(uint64_t size, uint64_t offset, uint64_t count, Read&& read) {
  requireExactReadRange(size, offset, count);
  while (count != 0) {
    const auto part = std::min(count, kExactReadRangeBytes);
    read(offset, part);
    offset += part;
    count -= part;
  }
}

}  // namespace pangrova::resource
