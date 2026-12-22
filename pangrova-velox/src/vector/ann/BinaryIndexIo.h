#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <istream>
#include <limits>
#include <ostream>
#include <span>
#include <type_traits>

namespace pangrova::vector::ann {

namespace detail {

// The immutable ANN wire format is explicitly little endian, independent of
// host byte order. Limit each stream operation and any conversion scratch.
inline constexpr size_t kIoChunkBytes = 64 * 1024;

template <typename T>
inline constexpr bool kWireElement = std::is_same_v<T, uint8_t> ||
    std::is_same_v<T, uint32_t> || std::is_same_v<T, uint64_t> ||
    std::is_same_v<T, int64_t> || std::is_same_v<T, float>;

static_assert(sizeof(float) == sizeof(uint32_t) &&
              std::numeric_limits<float>::is_iec559);

template <typename T>
using WireBits = std::conditional_t<sizeof(T) == 1, uint8_t,
    std::conditional_t<sizeof(T) == 4, uint32_t, uint64_t>>;

template <typename T>
inline void encodeLittleEndian(T value, unsigned char* bytes) {
  static_assert(kWireElement<T>);
  const auto bits = std::bit_cast<WireBits<T>>(value);
  for (size_t i = 0; i < sizeof(T); ++i) {
    bytes[i] = static_cast<unsigned char>(bits >> (8 * i));
  }
}

template <typename T>
inline T decodeLittleEndian(const unsigned char* bytes) {
  static_assert(kWireElement<T>);
  WireBits<T> bits = 0;
  for (size_t i = 0; i < sizeof(T); ++i) {
    bits = static_cast<WireBits<T>>(
        bits | (static_cast<WireBits<T>>(bytes[i]) << (8 * i)));
  }
  return std::bit_cast<T>(bits);
}

template <typename T>
inline void writeScalar(std::ostream& output, T value) {
  std::array<unsigned char, sizeof(T)> bytes;
  encodeLittleEndian(value, bytes.data());
  output.write(reinterpret_cast<const char*>(bytes.data()),
               static_cast<std::streamsize>(bytes.size()));
}

template <typename T>
inline bool readScalar(std::istream& input, T& value) {
  std::array<unsigned char, sizeof(T)> bytes;
  value = T{};
  if (!input.read(reinterpret_cast<char*>(bytes.data()),
                  static_cast<std::streamsize>(bytes.size()))) {
    return false;
  }
  value = decodeLittleEndian<T>(bytes.data());
  return true;
}

template <typename T, typename Function>
inline bool forChunks(std::span<T> values, Function&& operation) {
  constexpr size_t kElementsPerChunk = kIoChunkBytes / sizeof(T);
  while (!values.empty()) {
    auto chunk = values.first(std::min(values.size(), kElementsPerChunk));
    if (!operation(chunk)) {
      return false;
    }
    values = values.subspan(chunk.size());
  }
  return true;
}

}  // namespace detail

inline void writeUint32(std::ostream& output, uint32_t value) {
  detail::writeScalar(output, value);
}

inline void writeUint64(std::ostream& output, uint64_t value) {
  detail::writeScalar(output, value);
}

inline void writeFloat(std::ostream& output, float value) {
  detail::writeScalar(output, value);
}

inline bool readUint32(std::istream& input, uint32_t& value) {
  return detail::readScalar(input, value);
}

inline bool readUint64(std::istream& input, uint64_t& value) {
  return detail::readScalar(input, value);
}

inline bool readFloat(std::istream& input, float& value) {
  return detail::readScalar(input, value);
}

/** Read wire cells into already-admitted resident storage, not another full buffer.
 * The caller still validates its finite values, row identities and format bounds. */
template <typename T>
inline bool readLittleEndianArray(std::istream& input, std::span<T> values) {
  static_assert(detail::kWireElement<T>);
  if constexpr (std::endian::native == std::endian::little || sizeof(T) == 1) {
    return detail::forChunks(values, [&](std::span<T> chunk) {
      const auto bytes = std::as_writable_bytes(chunk);
      return static_cast<bool>(input.read(
          reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(bytes.size())));
    });
  } else {
    std::array<unsigned char, detail::kIoChunkBytes> scratch;
    return detail::forChunks(values, [&](std::span<T> chunk) {
      if (!input.read(reinterpret_cast<char*>(scratch.data()),
                      static_cast<std::streamsize>(chunk.size_bytes()))) {
        return false;
      }
      for (size_t i = 0; i < chunk.size(); ++i) {
        chunk[i] = detail::decodeLittleEndian<T>(scratch.data() + i * sizeof(T));
      }
      return true;
    });
  }
}

/** Serialize exact little-endian cells, checking the caller's owner before each bounded chunk. */
template <typename T, typename Checkpoint>
inline bool writeLittleEndianArray(std::ostream& output, std::span<const T> values,
                                   Checkpoint&& checkpoint) {
  static_assert(detail::kWireElement<T>);
  if constexpr (std::endian::native == std::endian::little || sizeof(T) == 1) {
    return detail::forChunks(values, [&](std::span<const T> chunk) {
      checkpoint();
      const auto bytes = std::as_bytes(chunk);
      return static_cast<bool>(output.write(
          reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size())));
    });
  } else {
    std::array<unsigned char, detail::kIoChunkBytes> scratch;
    return detail::forChunks(values, [&](std::span<const T> chunk) {
      checkpoint();
      for (size_t i = 0; i < chunk.size(); ++i) {
        detail::encodeLittleEndian(chunk[i], scratch.data() + i * sizeof(T));
      }
      return static_cast<bool>(output.write(
          reinterpret_cast<const char*>(scratch.data()),
          static_cast<std::streamsize>(chunk.size_bytes())));
    });
  }
}

/** Standalone callers retain the existing no-checkpoint serialization contract. */
template <typename T>
inline bool writeLittleEndianArray(std::ostream& output, std::span<const T> values) {
  return writeLittleEndianArray<T>(output, values, [] {});
}

}  // namespace pangrova::vector::ann
