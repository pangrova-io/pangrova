#include "indexing/index/ScalarIndexInput.h"

namespace pangrova::index::scalar {

std::u16string readUtf8(std::string_view bytes) {
  auto malformed = [] { throw std::runtime_error("Malformed UTF-8 index key"); };
  std::u16string result;
  size_t offset = 0;
  while (offset < bytes.size()) {
    const auto first = static_cast<uint8_t>(bytes[offset++]);
    if (first <= 0x7f) {
      result.push_back(static_cast<char16_t>(first));
      continue;
    }
    if ((first & 0xe0) == 0xc0) {
      if (first < 0xc2 || offset >= bytes.size()) malformed();
      const auto second = static_cast<uint8_t>(bytes[offset++]);
      if ((second & 0xc0) != 0x80) malformed();
      const auto code = static_cast<uint32_t>(((first & 0x1f) << 6) | (second & 0x3f));
      result.push_back(static_cast<char16_t>(code));
      continue;
    }
    if ((first & 0xf0) == 0xe0) {
      if (offset + 1 >= bytes.size()) malformed();
      const auto second = static_cast<uint8_t>(bytes[offset++]);
      const auto third = static_cast<uint8_t>(bytes[offset++]);
      const auto code = static_cast<uint32_t>(((first & 0x0f) << 12)
          | ((second & 0x3f) << 6) | (third & 0x3f));
      if ((second & 0xc0) != 0x80 || (third & 0xc0) != 0x80
          || code < 0x800 || (code >= 0xd800 && code <= 0xdfff)) {
        malformed();
      }
      result.push_back(static_cast<char16_t>(code));
      continue;
    }
    if ((first & 0xf8) == 0xf0) {
      if (offset + 2 >= bytes.size()) malformed();
      const auto second = static_cast<uint8_t>(bytes[offset++]);
      const auto third = static_cast<uint8_t>(bytes[offset++]);
      const auto fourth = static_cast<uint8_t>(bytes[offset++]);
      const auto code = static_cast<uint32_t>(((first & 0x07) << 18)
          | ((second & 0x3f) << 12) | ((third & 0x3f) << 6) | (fourth & 0x3f));
      if ((second & 0xc0) != 0x80 || (third & 0xc0) != 0x80
          || (fourth & 0xc0) != 0x80 || code < 0x10000 || code > 0x10ffff
          || (first == 0xf0 && second < 0x90) || (first == 0xf4 && second > 0x8f)) {
        malformed();
      }
      result.push_back(static_cast<char16_t>(0xd800 + ((code - 0x10000) >> 10)));
      result.push_back(static_cast<char16_t>(0xdc00 + ((code - 0x10000) & 0x3ff)));
      continue;
    }
    malformed();
  }
  return result;
}

}  // namespace pangrova::index::scalar
