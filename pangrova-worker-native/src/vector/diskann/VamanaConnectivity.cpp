// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "vector/diskann/VamanaGraph.h"

#include <algorithm>
#include <cmath>
#include <limits>
#include <stdexcept>


namespace pangrova::vector::diskann {

namespace {

constexpr int32_t kUnreached = -2;
constexpr int32_t kRoot = -1;

}  // namespace

uint64_t VamanaIndex::reachabilityScratchBytes(uint64_t count) {
  // The verified graph bound is at most one million vertices. Include one
  // dense byte mark and one uint32 ordinal queue, not a second graph copy.
  return count * (sizeof(uint8_t) + sizeof(int32_t));
}

bool VamanaIndex::hasCompleteReachability(
    resource::OwnerMemoryResource& owner, const std::function<void()>& checkpoint) const {
  if (numVectors_ <= 0 || medoid_ < 0 || medoid_ >= numVectors_ ||
      adjList_.size() != static_cast<size_t>(numVectors_)) {
    return false;
  }
  resource::OwnerVector<uint8_t> reached(static_cast<size_t>(numVectors_), 0, &owner);
  resource::OwnerVector<int32_t> order(&owner);
  order.reserve(static_cast<size_t>(numVectors_));
  reached[static_cast<size_t>(medoid_)] = 1;
  order.push_back(static_cast<int32_t>(medoid_));
  for (size_t next = 0; next < order.size(); ++next) {
    if ((next & 255U) == 0) checkpoint();
    const auto& edges = adjList_[static_cast<size_t>(order[next])];
    if (edges.size() > static_cast<size_t>(config_.maxDegree)) return false;
    for (const auto& edge : edges) {
      if (edge.nodeId < 0 || edge.nodeId >= numVectors_ ||
          !std::isfinite(edge.distance) || edge.distance < 0) {
        return false;
      }
      auto& visited = reached[static_cast<size_t>(edge.nodeId)];
      if (visited == 0) {
        visited = 1;
        order.push_back(static_cast<int32_t>(edge.nodeId));
      }
    }
  }
  return order.size() == static_cast<size_t>(numVectors_);
}

void VamanaIndex::repairReachability(
    const float* vectors, const VamanaBuildContext& context) {
  // BFS parents are the protected spanning tree of the already reachable
  // subgraph. Reverse pruning may have removed an incoming path without
  // violating a node's local degree bound. Never replace a tree edge.
  resource::OwnerVector<int32_t> parents(
      static_cast<size_t>(numVectors_), kUnreached, &context.scratch);
  resource::OwnerVector<int32_t> order(&context.scratch);
  order.reserve(static_cast<size_t>(numVectors_));
  parents[static_cast<size_t>(medoid_)] = kRoot;
  order.push_back(static_cast<int32_t>(medoid_));
  size_t visited = 0;
  auto expand = [&] {
    while (visited < order.size()) {
      if ((visited & 255U) == 0) context.checkpoint();
      const int32_t node = order[visited++];
      for (const auto& edge : adjList_[static_cast<size_t>(node)]) {
        auto& parent = parents.at(static_cast<size_t>(edge.nodeId));
        if (parent == kUnreached) {
          parent = node;
          order.push_back(static_cast<int32_t>(edge.nodeId));
        }
      }
    }
  };
  expand();
  if (order.size() == static_cast<size_t>(numVectors_)) return;

  // Each donor is examined monotonically. A tree of R reachable nodes has
  // exactly R-1 protected edges, and R*maxDegree >= R slots. Thus at least
  // one free slot or non-tree edge exists even when maxDegree == 1.
  // First prefer free capacity; if none exists, replace a farthest non-tree
  // edge in stable BFS order. Already reached vertices remain reachable.
  size_t freeCursor = 0;
  size_t replaceCursor = 0;
  for (int32_t target = 0; target < numVectors_; ++target) {
    if (parents[static_cast<size_t>(target)] != kUnreached) continue;
    context.checkpoint();
    int32_t donor = kUnreached;
    size_t slot = 0;
    bool append = false;
    while (freeCursor < order.size()) {
      donor = order[freeCursor];
      const auto& edges = adjList_[static_cast<size_t>(donor)];
      if (edges.size() < static_cast<size_t>(config_.maxDegree)) {
        append = true;
        break;
      }
      donor = kUnreached;
      ++freeCursor;
    }
    if (!append) {
      while (replaceCursor < order.size()) {
        donor = order[replaceCursor];
        const auto& edges = adjList_[static_cast<size_t>(donor)];
        slot = edges.size();
        for (size_t index = 0; index < edges.size(); ++index) {
          const auto& edge = edges[index];
          if (parents[static_cast<size_t>(edge.nodeId)] == donor) continue;
          if (slot == edges.size() || edge.distance > edges[slot].distance ||
              (edge.distance == edges[slot].distance && edge.nodeId > edges[slot].nodeId)) {
            slot = index;
          }
        }
        if (slot != edges.size()) break;
        donor = kUnreached;
        ++replaceCursor;
      }
    }
    if (donor == kUnreached) {
      throw std::logic_error("DiskANN protected traversal tree has no bridge slot");
    }
    auto& edges = adjList_[static_cast<size_t>(donor)];
    const NeighborEntry bridge{target, finiteGraphDistance(
        vectors + static_cast<int64_t>(donor) * config_.dimension,
        vectors + static_cast<int64_t>(target) * config_.dimension,
        static_cast<size_t>(config_.dimension))};
    if (append) {
      edges.push_back(bridge);
    } else {
      edges[slot] = bridge;
    }
    parents[static_cast<size_t>(target)] = donor;
    order.push_back(target);
    // Import the whole newly reachable component. Future donor choices can
    // use its free capacity, but must preserve all newly protected tree edges.
    expand();
  }
}

}  // namespace pangrova::vector::diskann
