#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace pangrova::delete_filter {

// In-memory key framing only. Neither null nor a delimiter can be confused
// with a value or a boundary inside an arbitrary string or binary field.
inline void appendNullEqualityKey(std::string& key) {
  key.push_back('\0');
}

inline void appendEqualityKey(std::string& key, std::string_view value) {
  key.push_back('\1');
  uint64_t length = value.size();
  for (unsigned byte = 0; byte < sizeof(length); ++byte) {
    key.push_back(static_cast<char>(length & 0xff));
    length >>= 8;
  }
  key.append(value);
}

}  // namespace pangrova::delete_filter
