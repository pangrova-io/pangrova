#pragma once

#include <cmath>
#include <cstdint>
#include <stdexcept>
#include <string_view>
#include <vector>

#include "indexing/index/ScalarIndexInput.h"

namespace pangrova::index::spatial {

/** Finite planar bounds; the SQL residual remains authoritative on exact rows. */
struct Box {
  double min_x;
  double min_y;
  double max_x;
  double max_y;

  bool valid() const {
    return std::isfinite(min_x) && std::isfinite(min_y) && std::isfinite(max_x) &&
        std::isfinite(max_y) && min_x <= max_x && min_y <= max_y;
  }

  bool intersects(const Box& other) const {
    return !(max_x < other.min_x || other.max_x < min_x ||
        max_y < other.min_y || other.max_y < min_y);
  }

  bool encloses(const Box& other) const {
    return min_x <= other.min_x && min_y <= other.min_y &&
        max_x >= other.max_x && max_y >= other.max_y;
  }
};

/**
 * Conservative reader for the canonical Java RTreeSerializer scalar payload.
 * Return true only after every branch/leaf has been checked, so malformed bytes
 * can never authorize dropping a file. This excludes a file only for a disjoint
 * closed search box; it never replaces the exact SQL predicate.
 */
inline bool excludesBox(std::string_view payload, const Box& query) {
  constexpr uint32_t kMaxNodes = 65'536;
  constexpr uint32_t kTwoDimensions = 2;
  constexpr uint32_t kMinNodeBytes = 1 + 4 + 4 * 8 + 4;
  if (!query.valid() || payload.size() < 8) return false;
  try {
    index::scalar::Input input{payload};
    const auto leaf_count = input.readU32();
    const auto node_count = input.readU32();
    if (node_count == 0) return false;
    if (leaf_count == 0 || leaf_count > node_count || node_count > kMaxNodes ||
        node_count > input.remaining() / kMinNodeBytes) {
      return false;
    }

    // The canonical writer flattens from root to leaves, so every node except
    // the root must be assigned exactly once by an earlier finite parent MBR.
    std::vector<uint32_t> parents(node_count, kMaxNodes);
    std::vector<Box> bounds;
    bounds.reserve(node_count);
    uint32_t observed_leaves = 0;
    bool may_match = false;
    for (uint32_t ordinal = 0; ordinal < node_count; ++ordinal) {
      const auto leaf = input.readByte();
      if (leaf > 1 || input.readU32() != kTwoDimensions) return false;
      const Box node{input.readDouble(), input.readDouble(), input.readDouble(), input.readDouble()};
      const auto children = input.readU32();
      if (!node.valid() || children > input.remaining() / 4 ||
          (leaf == 1 && children != 0) || (leaf == 0 && children == 0)) {
        return false;
      }
      if (ordinal != 0 && (parents[ordinal] == kMaxNodes || !bounds[parents[ordinal]].encloses(node))) {
        return false;
      }
      bounds.push_back(node);
      if (leaf == 1) {
        ++observed_leaves;
        may_match |= node.intersects(query);
      }
      for (uint32_t child_index = 0; child_index < children; ++child_index) {
        const auto child = input.readU32();
        if (child <= ordinal || child >= node_count || parents[child] != kMaxNodes) return false;
        parents[child] = ordinal;
      }
    }
    return observed_leaves == leaf_count && input.remaining() == 0 && !may_match;
  } catch (const std::runtime_error&) {
    return false;
  }
}

} // namespace pangrova::index::spatial
