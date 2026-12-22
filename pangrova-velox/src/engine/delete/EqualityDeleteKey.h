#pragma once

#include <cstddef>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>

namespace pangrova::delete_filter {

// In-memory key framing only. Neither null nor a delimiter can be confused
// with a value or a boundary inside an arbitrary string or binary field.
inline void appendNullEqualityKey(
    std::string& key, size_t limit = std::numeric_limits<size_t>::max()) {
  if (key.size() >= limit) {
    throw std::length_error("Iceberg equality delete key byte budget exceeded");
  }
  key.push_back('\0');
}

inline void appendEqualityKey(
    std::string& key, std::string_view value, size_t limit = std::numeric_limits<size_t>::max()) {
  constexpr size_t prefix = 1 + sizeof(uint64_t);
  if (key.size() > limit || prefix > limit - key.size()
      || value.size() > limit - key.size() - prefix) {
    throw std::length_error("Iceberg equality delete key byte budget exceeded");
  }
  key.push_back('\1');
  uint64_t length = value.size();
  for (unsigned byte = 0; byte < sizeof(length); ++byte) {
    key.push_back(static_cast<char>(length & 0xff));
    length >>= 8;
  }
  key.append(value);
}

}  // namespace pangrova::delete_filter
