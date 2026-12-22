#pragma once

#include <bit>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>

namespace pangrova::index::scalar {

/// Bounded reader for SerdeCodec primitives and Java DataOutputStream strings.
class Input {
 public:
  explicit Input(std::string_view bytes) : bytes_(bytes) {}

  size_t remaining() const { return bytes_.size() - position_; }

  uint8_t readByte() {
    if (remaining() < 1) malformed();
    return static_cast<uint8_t>(bytes_[position_++]);
  }

  uint16_t readU16() {
    if (remaining() < 2) malformed();
    const auto* raw = reinterpret_cast<const unsigned char*>(bytes_.data() + position_);
    position_ += 2;
    return static_cast<uint16_t>((raw[0] << 8) | raw[1]);
  }

  uint32_t readU32() {
    if (remaining() < 4) malformed();
    const auto* raw = reinterpret_cast<const unsigned char*>(bytes_.data() + position_);
    position_ += 4;
    return (static_cast<uint32_t>(raw[0]) << 24) |
           (static_cast<uint32_t>(raw[1]) << 16) |
           (static_cast<uint32_t>(raw[2]) << 8) | raw[3];
  }

  int32_t readI32() { return std::bit_cast<int32_t>(readU32()); }

  int64_t readI64() {
    const auto high = readU32();
    const auto low = readU32();
    return std::bit_cast<int64_t>((static_cast<uint64_t>(high) << 32) | low);
  }

  double readDouble() { return std::bit_cast<double>(static_cast<uint64_t>(readI64())); }

  float readFloat() { return std::bit_cast<float>(readU32()); }

  std::string_view readBytes(size_t length) {
    if (length > remaining()) malformed();
    auto result = bytes_.substr(position_, length);
    position_ += length;
    return result;
  }

  void skip(size_t length) {
    if (length > remaining()) malformed();
    position_ += length;
  }

  std::u16string readModifiedUtf8() {
    const auto length = readU16();
    const auto bytes = readBytes(length);
    std::u16string result;
    result.reserve(length);
    size_t offset = 0;
    while (offset < bytes.size()) {
      const auto first = static_cast<uint8_t>(bytes[offset++]);
      if (first >= 0x01 && first <= 0x7f) {
        result.push_back(static_cast<char16_t>(first));
        continue;
      }
      if (first == 0xc0 && offset < bytes.size()
          && static_cast<uint8_t>(bytes[offset]) == 0x80) {
        ++offset;
        result.push_back(u'\0');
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
        if ((second & 0xc0) != 0x80 || (third & 0xc0) != 0x80
            || (first == 0xe0 && second < 0xa0)) {
          malformed();
        }
        const auto code = static_cast<uint32_t>(((first & 0x0f) << 12)
            | ((second & 0x3f) << 6) | (third & 0x3f));
        result.push_back(static_cast<char16_t>(code));
        continue;
      }
      malformed();
    }
    return result;
  }

 private:
  [[noreturn]] static void malformed() {
    throw std::runtime_error("Malformed scalar index value");
  }

  std::string_view bytes_;
  size_t position_ = 0;
};

std::u16string readUtf8(std::string_view bytes);

}  // namespace pangrova::index::scalar
