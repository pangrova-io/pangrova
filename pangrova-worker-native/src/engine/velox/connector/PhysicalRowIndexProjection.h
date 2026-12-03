#pragma once

#include <algorithm>
#include <cstddef>
#include <stdexcept>
#include <vector>

namespace pangrova::velox {

// Keep real file fields contiguous in DWIO. The inverse restores requested
// ordering by moving child vector references, never copying their row payloads.
template <typename Field>
void movePhysicalRowIndexToEnd(std::vector<Field>& fields, size_t channel) {
  if (channel >= fields.size()) {
    throw std::invalid_argument("Physical row-index projection channel is out of range");
  }
  std::rotate(fields.begin() + channel, fields.begin() + channel + 1, fields.end());
}

template <typename Field>
void restorePhysicalRowIndexFromEnd(std::vector<Field>& fields, size_t channel) {
  if (channel >= fields.size()) {
    throw std::invalid_argument("Physical row-index projection channel is out of range");
  }
  std::rotate(fields.begin() + channel, fields.end() - 1, fields.end());
}

}  // namespace pangrova::velox
