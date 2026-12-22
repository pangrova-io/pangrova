// Internal contiguous-input validation shared by SQL vector adapters and their layout oracle.
#pragma once

#include <algorithm>
#include <bit>
#include <cstdint>
#include <limits>
#include <span>
#include <type_traits>

namespace pangrova::vector::detail {

template <typename T>
bool finiteContiguous(std::span<const T> values) {
  static_assert(std::is_same_v<T, float> || std::is_same_v<T, double>);
  static_assert(std::numeric_limits<T>::is_iec559);
  using Bits = std::conditional_t<std::is_same_v<T, float>, uint32_t, uint64_t>;
  constexpr Bits exponentMask = std::is_same_v<T, float>
      ? static_cast<Bits>(0x7f800000U)
      : static_cast<Bits>(0x7ff0000000000000ULL);
  // Validate every element using an integer reduction over the IEEE exponent.
  // This is vectorizable without fast-math and rejects both NaN and infinity,
  // while preserving any finite values (including signed zero/subnormals).
  Bits invalid = 0;
  for (T value : values) {
    invalid |= (std::bit_cast<Bits>(value) & exponentMask) == exponentMask;
  }
  return invalid == 0;
}

// Called only after the source span was validated. The caller owns a buffer
// of the same size; conversion is exactly the SQL REAL-to-DOUBLE promotion.
inline void widenReal(std::span<const float> source, double* destination) {
  std::transform(source.begin(), source.end(), destination,
      [](float value) { return static_cast<double>(value); });
}

}  // namespace pangrova::vector::detail
