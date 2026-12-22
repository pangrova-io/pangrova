#pragma once

#include <cstdint>
#include <optional>

namespace pangrova::lance {

enum class RetainedBlobWindowMode { NullDescriptor, EmptyInterior, Carrier };

/// An exact retained descriptor has one permitted read path for a given window.
/// A missing row never has a descriptor and therefore must not reach this boundary.
constexpr std::optional<RetainedBlobWindowMode> planRetainedBlobWindow(bool isNull, uint64_t size,
    uint64_t offset, uint64_t length, bool hasCarrier) noexcept {
  if (isNull) {
    if (size != 0 || offset != 0 || length != 0 || hasCarrier) {
      return std::nullopt;
    }
    return RetainedBlobWindowMode::NullDescriptor;
  }
  if (offset > size || length > size - offset) {
    return std::nullopt;
  }
  // Even a zero-byte EOF request reopens the exact carrier. Only an interior
  // zero-byte request can be served by a joined descriptor alone.
  const bool needsCarrier = length != 0 || offset == size;
  if (needsCarrier != hasCarrier) {
    return std::nullopt;
  }
  return needsCarrier ? RetainedBlobWindowMode::Carrier : RetainedBlobWindowMode::EmptyInterior;
}

}  // namespace pangrova::lance
