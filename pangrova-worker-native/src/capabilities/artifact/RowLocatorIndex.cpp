// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "capabilities/artifact/RowLocatorIndex.h"

#include <algorithm>
#include <limits>
#include <stdexcept>

#include "capabilities/artifact/RowLocatorSidecar.h"

namespace pangrova::artifact {
namespace {

constexpr size_t kValidationCheckpointInterval = 4096;

}  // namespace

RowLocatorIndex::RowLocatorIndex(resource::OwnerMemoryResource& owner)
    : owner_(owner), positions_(&owner), direct_(&owner), inverse_(&owner) {}

void RowLocatorIndex::load(
    const std::string& path,
    uint64_t expected_count,
    Lookup lookup,
    const std::function<void()>& checkpoint) {
  if (!positions_.empty()) {
    throw std::logic_error("ANN row-locator index is immutable once loaded");
  }
  if (!checkpoint || expected_count == 0 || expected_count > positions_.max_size()) {
    throw std::invalid_argument("ANN row-locator index requires a bounded owner and count");
  }

  // Construct locally to preserve the memory owner and leave no partial index
  // on malformed input, cancellation, or allocation failure.
  resource::OwnerVector<uint64_t> positions(
      static_cast<size_t>(expected_count), &owner_);
  resource::OwnerVector<uint32_t> direct(&owner_);
  resource::OwnerVector<InverseEntry> inverse(&owner_);
  bool ascending = true;
  bool contiguous = true;
  uint64_t first = std::numeric_limits<uint64_t>::max();
  uint64_t last = 0;
  const auto actual_count = RowLocatorSidecar::visitPhysicalRowPositions(
      path, expected_count, [&](uint64_t node, uint64_t position) {
        checkpoint();
        if (position > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
          throw std::runtime_error("ANN physical locator is invalid");
        }
        const auto ordinal = static_cast<size_t>(node);
        if (ordinal != 0) {
          const auto previous = positions[ordinal - 1];
          if (position == previous) {
            throw std::runtime_error("ANN physical locator is duplicated");
          }
          ascending &= position > previous;
          contiguous &= position == previous + 1;
        }
        first = std::min(first, position);
        last = std::max(last, position);
        positions.at(ordinal) = position;
      });
  if (actual_count != expected_count) {
    throw std::runtime_error("ANN row-locator count differs from the graph");
  }

  auto order = Order::FORWARD_ONLY;
  if (lookup == Lookup::BIDIRECTIONAL && ascending) {
    order = contiguous ? Order::CONTIGUOUS : Order::ASCENDING;
  } else if (!ascending) {
    // Unordered v1 sidecars remain supported. Check uniqueness exactly, even
    // for forward-only retrieval. Both inverse representations are flat owner
    // allocations, with no separately allocated hash nodes or bucket growth.
    checkpoint();
    size_t comparisons = 0;
    const auto check = [&] {
      if (++comparisons == kValidationCheckpointInterval) {
        checkpoint();
        comparisons = 0;
      }
    };
    if (lookup == Lookup::BIDIRECTIONAL) {
      // Physical positions are bounded signed row IDs, so this span cannot
      // overflow. Choose direct addressing only when all ordinals fit and the
      // proven span costs no more than the sparse pair representation.
      const uint64_t span = last - first + 1;
      constexpr uint64_t pair_to_slot = sizeof(InverseEntry) / sizeof(uint32_t);
      if (expected_count <= kMissing && span <= direct.max_size() &&
          span <= expected_count * pair_to_slot) {
        direct.resize(static_cast<size_t>(span), kMissing);
        for (size_t ordinal = 0; ordinal < positions.size(); ++ordinal) {
          check();
          auto& slot = direct[static_cast<size_t>(positions[ordinal] - first)];
          if (slot != kMissing) {
            throw std::runtime_error("ANN physical locator is duplicated");
          }
          slot = static_cast<uint32_t>(ordinal);
        }
        order = Order::DIRECT;
      } else {
        inverse.resize(positions.size());
        for (size_t ordinal = 0; ordinal < positions.size(); ++ordinal) {
          check();
          inverse[ordinal] = {positions[ordinal], ordinal};
        }
        std::sort(inverse.begin(), inverse.end(), [&](const auto& left, const auto& right) {
          check();
          return left.position < right.position;
        });
        if (std::adjacent_find(inverse.begin(), inverse.end(), [&](const auto& left, const auto& right) {
              check();
              return left.position == right.position;
            }) != inverse.end()) {
          throw std::runtime_error("ANN physical locator is duplicated");
        }
        order = Order::PERMUTED;
      }
    } else {
      // Preserve the existing forward-only scratch/validation path for an
      // unordered source; it does not retain an inverse representation.
      auto ordered = positions;
      std::sort(ordered.begin(), ordered.end());
      checkpoint();
      if (std::adjacent_find(ordered.begin(), ordered.end()) != ordered.end()) {
        throw std::runtime_error("ANN physical locator is duplicated");
      }
    }
    if (lookup == Lookup::BIDIRECTIONAL) checkpoint();
  }

  positions_.swap(positions);
  direct_.swap(direct);
  inverse_.swap(inverse);
  first_position_ = first;
  order_ = order;
}

std::optional<size_t> RowLocatorIndex::searchPosition(uint64_t position) const {
  if (order_ == Order::FORWARD_ONLY) {
    throw std::logic_error("ANN row-locator inverse lookup is not enabled");
  }
  if (order_ == Order::ASCENDING) {
    const auto found = std::lower_bound(positions_.begin(), positions_.end(), position);
    return found != positions_.end() && *found == position
        ? std::optional<size_t>(static_cast<size_t>(found - positions_.begin()))
        : std::nullopt;
  }
  const auto found = std::lower_bound(inverse_.begin(), inverse_.end(), position,
      [](const InverseEntry& entry, uint64_t target) { return entry.position < target; });
  return found != inverse_.end() && found->position == position
      ? std::optional<size_t>(found->ordinal) : std::nullopt;
}

}  // namespace pangrova::artifact
