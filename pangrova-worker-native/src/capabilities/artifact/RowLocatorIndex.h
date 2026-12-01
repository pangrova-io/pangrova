// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <optional>
#include <span>
#include <string>

#include "engine/resource/OwnerMemoryResource.h"

namespace pangrova::artifact {

/**
 * Owner-charged in-memory node ordinal to physical row mapping derived from
 * the existing immutable sidecar. There is no persisted index format change.
 * Ordered sources need no additional inverse storage. Arbitrary legacy order
 * uses either a compact direct inverse over a proven dense span, or a sorted
 * vector of (position, ordinal) pairs for large, sparse spans.
 */
class RowLocatorIndex final {
 public:
  enum class Lookup { FORWARD_ONLY, BIDIRECTIONAL };

  explicit RowLocatorIndex(resource::OwnerMemoryResource& owner);
  RowLocatorIndex(const RowLocatorIndex&) = delete;
  RowLocatorIndex& operator=(const RowLocatorIndex&) = delete;

  void load(const std::string& path, uint64_t expected_count, Lookup lookup,
            const std::function<void()>& checkpoint);

  size_t size() const noexcept { return positions_.size(); }
  std::span<const uint64_t> positions() const noexcept { return positions_; }
  uint64_t positionForNode(size_t node) const { return positions_.at(node); }
  std::optional<size_t> nodeForPosition(uint64_t position) const {
    if (order_ == Order::CONTIGUOUS) {
      if (position < first_position_) return std::nullopt;
      const auto offset = position - first_position_;
      return offset < positions_.size()
          ? std::optional<size_t>(static_cast<size_t>(offset)) : std::nullopt;
    }
    if (order_ == Order::DIRECT) {
      if (position < first_position_) return std::nullopt;
      const auto offset = position - first_position_;
      if (offset >= direct_.size()) return std::nullopt;
      const auto node = direct_[static_cast<size_t>(offset)];
      return node != kMissing ? std::optional<size_t>(node) : std::nullopt;
    }
    return searchPosition(position);
  }

 private:
  enum class Order { FORWARD_ONLY, CONTIGUOUS, ASCENDING, DIRECT, PERMUTED };
  struct InverseEntry {
    uint64_t position;
    size_t ordinal;
  };
  static constexpr uint32_t kMissing = std::numeric_limits<uint32_t>::max();

  std::optional<size_t> searchPosition(uint64_t position) const;

  resource::OwnerMemoryResource& owner_;
  resource::OwnerVector<uint64_t> positions_;
  resource::OwnerVector<uint32_t> direct_;
  resource::OwnerVector<InverseEntry> inverse_;
  uint64_t first_position_{0};
  Order order_{Order::FORWARD_ONLY};
};

}  // namespace pangrova::artifact
