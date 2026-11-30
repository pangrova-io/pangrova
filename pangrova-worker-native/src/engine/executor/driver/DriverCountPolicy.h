#pragma once

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <optional>
#include <string_view>
#include <system_error>

namespace pangrova::executor {

// A logical driver count is not a physical CPU reservation. Zero explicitly
// requests the existing default; malformed input must not partially parse.
inline std::optional<int32_t> parseDriverCount(std::string_view text) {
  if (text.empty() || text.front() < '0' || text.front() > '9') {
    return std::nullopt;
  }
  int32_t count = 0;
  const auto end = text.data() + text.size();
  const auto parsed = std::from_chars(text.data(), end, count);
  if (parsed.ec != std::errc{} || parsed.ptr != end) {
    return std::nullopt;
  }
  return count;
}

// Preserve the effective production policy: a valid positive explicit count
// wins (including one parallel driver); otherwise use the existing default.
inline int32_t resolveDriverCount(int32_t grantedCpuSlots,
                                  std::optional<int32_t> requested = std::nullopt) {
  return requested && *requested > 0 ? *requested : std::max(2, grantedCpuSlots);
}

}  // namespace pangrova::executor
