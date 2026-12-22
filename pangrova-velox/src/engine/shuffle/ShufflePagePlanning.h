#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <stdexcept>

namespace pangrova::shuffle {

// The byte ceiling is validated again on actual encoded Arrow IPC. This only
// plans uniform average-row groups, then applies the independent row ceiling.
// Preserve the existing group/row ordering without materializing one estimate
// per input row or a vector of all page ranges.
template <typename Emit>
bool forEachPlannedShuffleRange(
    size_t rows, uint64_t estimatedRowBytes, size_t byteBudget,
    size_t rowLimit, Emit&& emit) {
  if (byteBudget == 0 || rowLimit == 0) {
    throw std::invalid_argument("Shuffle page grants must be positive");
  }
  if (rows == 0) return true;
  const auto average = std::min<uint64_t>(estimatedRowBytes, byteBudget);
  const auto groupRows = average == 0 ? rows :
      std::min<uint64_t>(rows, byteBudget / average);
  for (size_t begin = 0; begin < rows;) {
    const auto count = std::min<size_t>(groupRows, rows - begin);
    for (size_t offset = 0; offset < count;) {
      const auto length = std::min(rowLimit, count - offset);
      if (!emit(begin + offset, length)) return false;
      offset += length;
    }
    begin += count;
  }
  return true;
}

}  // namespace pangrova::shuffle
