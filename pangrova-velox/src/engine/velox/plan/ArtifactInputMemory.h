// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <limits>
#include <stdexcept>

#include "engine/resource/OwnerMemoryResource.h"

namespace pangrova::velox {

/**
 * Single-driver materialized-input admission on top of the existing operator
 * owner. Counts actual allocation requests, including simultaneously live old
 * and new vector buffers, hash buckets and nodes. The owner still accounts
 * allocator rounding and the operator's other allocations in its leaf pool.
 * Every container using this resource must be destroyed before it.
 */
class ArtifactInputMemory final : public resource::OwnerMemoryResource {
 public:
  ArtifactInputMemory(resource::OwnerMemoryResource& owner, uint64_t limit_bytes)
      : owner_(owner), limit_bytes_(limit_bytes) {}

  ~ArtifactInputMemory() override {
    if (live_bytes_ != 0) {
      std::terminate();
    }
  }

  ArtifactInputMemory(const ArtifactInputMemory&) = delete;
  ArtifactInputMemory& operator=(const ArtifactInputMemory&) = delete;

  uint64_t liveBytes() const noexcept { return live_bytes_; }
  uint64_t peakBytes() const noexcept { return peak_bytes_; }
  uint64_t availableBytes() const noexcept { return limit_bytes_ - live_bytes_; }

  /**
   * Admits one complete batch of dense rows. Geometric spare capacity is
   * optional: prefer a smaller growth when future locator allocations may
   * need the remaining grant. The old capacity remains charged throughout
   * reserve, and the allocator rejects any unexpected larger request.
   */
  template <typename T>
  void reserveDenseRows(resource::OwnerVector<T>& values, size_t rows,
                        size_t dimension, uint64_t locator_headroom) {
    if (values.get_allocator().resource() != this || dimension == 0 ||
        rows > (values.max_size() - values.size()) / dimension) {
      throw std::invalid_argument("Artifact dense input shape or allocation owner is invalid");
    }
    const size_t required = values.size() + rows * dimension;
    if (required <= values.capacity()) {
      return;
    }
    const uint64_t available = availableBytes();
    if (required > available / sizeof(T)) {
      throw std::runtime_error("RESOURCE_EXHAUSTED: Artifact vector growth exceeds memory grant");
    }
    const auto preferred = values.capacity() > values.max_size() / 2
        ? values.max_size() : values.capacity() * 2;
    // A conservative locator-growth allowance constrains optional slack only.
    // Do not reject exact vector growth merely because this allowance was
    // pessimistic; subsequent locator allocations remain strictly admitted.
    const uint64_t speculative_bytes = available - std::min(available, locator_headroom);
    const auto speculative_capacity = static_cast<size_t>(std::min<uint64_t>(
        values.max_size(), speculative_bytes / sizeof(T)));
    values.reserve(std::max(required, std::min(preferred, speculative_capacity)));
  }

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    if (bytes > availableBytes()) {
      throw std::runtime_error("RESOURCE_EXHAUSTED: Artifact input allocation exceeds memory grant");
    }
    void* result = owner_.allocate(bytes, alignment);
    live_bytes_ += bytes;
    peak_bytes_ = std::max(peak_bytes_, live_bytes_);
    return result;
  }

  void do_deallocate(void* pointer, size_t bytes, size_t alignment) override {
    if (bytes > live_bytes_) {
      std::terminate();
    }
    owner_.deallocate(pointer, bytes, alignment);
    live_bytes_ -= bytes;
  }

  bool do_is_equal(const resource::OwnerMemoryResource& other) const noexcept override {
    return this == &other;
  }

  resource::OwnerMemoryResource& owner_;
  const uint64_t limit_bytes_;
  uint64_t live_bytes_{0};
  uint64_t peak_bytes_{0};
};

/** Reserve extra locator headroom only for optional geometric capacity. */
inline uint64_t artifactLocatorHeadroom(uint64_t rows) noexcept {
  constexpr uint64_t kBytesPerRow = 128; // existing ANN locator allowance
  return rows > std::numeric_limits<uint64_t>::max() / kBytesPerRow
      ? std::numeric_limits<uint64_t>::max() : rows * kBytesPerRow;
}

}  // namespace pangrova::velox
