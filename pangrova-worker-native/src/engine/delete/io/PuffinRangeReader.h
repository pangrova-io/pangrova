#pragma once

#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

namespace pangrova::delete_filter::io {

// Header and footer parsing requires only exact bounded ranges, regardless of
// how many unrelated blobs are packed into a single immutable Puffin object.
struct PuffinRangeReader final {
  static constexpr uint64_t kMagicSize = 4;
  static constexpr uint64_t kFixedFooterSize = 12;
  static constexpr uint64_t kMaximumFooterBytes = 64ULL * 1024 * 1024;
  static constexpr uint64_t kMaximumBitmapBytes = 256ULL * 1024 * 1024;

  struct Footer {
    uint64_t dataEnd;
    std::string json;
  };

  static uint32_t little32(std::string_view bytes, size_t offset) {
    if (offset > bytes.size() || bytes.size() - offset < 4) {
      throw std::runtime_error("Truncated Puffin little-endian field");
    }
    uint32_t result = 0;
    for (unsigned i = 0; i < 4; ++i) {
      result |= uint32_t{static_cast<uint8_t>(bytes[offset + i])} << (8 * i);
    }
    return result;
  }

  template <typename Read>
  static std::string exact(uint64_t size, uint64_t offset, uint64_t bytes, Read&& read) {
    if (bytes == 0 || offset > size || bytes > size - offset) {
      throw std::runtime_error("Puffin range outside immutable object");
    }
    auto value = read(offset, bytes);
    if (value.size() != bytes) {
      throw std::runtime_error("Truncated Puffin range read");
    }
    return value;
  }

  template <typename Read>
  static Footer footer(uint64_t size, Read&& read) {
    if (size < 2 * kMagicSize + kFixedFooterSize) {
      throw std::runtime_error("Puffin file is too small");
    }
    if (exact(size, 0, kMagicSize, read) != "PFA1") {
      throw std::runtime_error("Invalid Puffin header magic");
    }
    const auto fixedOffset = size - kFixedFooterSize;
    const auto fixed = exact(size, fixedOffset, kFixedFooterSize, read);
    if (std::string_view(fixed).substr(8) != "PFA1") {
      throw std::runtime_error("Invalid Puffin footer-end magic");
    }
    const auto length = little32(fixed, 0);
    if (length == 0 || length > kMaximumFooterBytes || length > fixedOffset - 2 * kMagicSize) {
      throw std::runtime_error("Invalid or oversized Puffin footer payload");
    }
    if (little32(fixed, 4) != 0) {
      throw std::runtime_error("Compressed or unknown Puffin footer flags are unsupported");
    }
    const auto dataEnd = fixedOffset - length - kMagicSize;
    auto bytes = exact(size, dataEnd, kMagicSize + length, read);
    if (std::string_view(bytes).substr(0, kMagicSize) != "PFA1") {
      throw std::runtime_error("Invalid Puffin footer-start magic");
    }
    bytes.erase(0, kMagicSize);
    return {dataEnd, std::move(bytes)};
  }

  template <typename Read>
  static std::string bitmap(uint64_t size, uint64_t dataEnd, uint64_t offset, uint64_t length, Read&& read) {
    if (dataEnd > size || offset < kMagicSize || length < 20 || length > kMaximumBitmapBytes
        || offset > dataEnd || length > dataEnd - offset) {
      throw std::runtime_error("Deletion vector blob outside the Puffin region or admitted bitmap limit");
    }
    return exact(size, offset, length, read);
  }
};

}  // namespace pangrova::delete_filter::io
