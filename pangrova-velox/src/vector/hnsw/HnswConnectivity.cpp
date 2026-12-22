// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "vector/hnsw/HnswConnectivity.h"

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <vector>

namespace pangrova::vector::hnsw::detail {
namespace {

constexpr uint32_t kUnassigned = std::numeric_limits<uint32_t>::max();

struct Components {
  resource::OwnerVector<uint32_t> membership;
  resource::OwnerVector<uint32_t> minimum;
};

struct DfsFrame {
  uint32_t node;
  uint32_t next_edge;
};

// Iterative Tarjan: one forward traversal, no reverse-edge copy and no
// recursion proportional to the number of source vectors.
Components stronglyConnectedComponents(const LevelGraph& graph, size_t maximum,
    resource::OwnerMemoryResource& owner, const std::function<void()>& checkpoint) {
  const size_t size = graph.size();
  resource::OwnerVector<uint32_t> discovery(size, kUnassigned, &owner);
  resource::OwnerVector<uint32_t> low(size, &owner);
  resource::OwnerVector<uint8_t> active(size, 0, &owner);
  resource::OwnerVector<uint32_t> stack(&owner);
  resource::OwnerVector<DfsFrame> frames(&owner);
  stack.reserve(size);
  frames.reserve(size);
  Components result{resource::OwnerVector<uint32_t>(size, kUnassigned, &owner),
      resource::OwnerVector<uint32_t>(&owner)};
  result.minimum.reserve(size);
  uint32_t sequence = 0;
  size_t work = 0;
  const auto live = [&] { if ((++work % 256) == 0) checkpoint(); };
  auto discover = [&](uint32_t node) {
    discovery[node] = low[node] = sequence++;
    active[node] = 1;
    stack.push_back(node);
    frames.push_back({node, 0});
  };
  for (uint32_t root = 0; root < size; ++root) {
    live();
    if (discovery[root] != kUnassigned) continue;
    discover(root);
    while (!frames.empty()) {
      live();
      auto& frame = frames.back();
      const uint32_t node = frame.node;
      if (graph[node].empty()) throw std::logic_error("HNSW node lacks level zero");
      const auto& edges = graph[node][0];
      if (edges.size() > maximum) throw std::logic_error("HNSW level zero degree exceeds its bound");
      if (frame.next_edge < edges.size()) {
        const auto target = edges[frame.next_edge++];
        if (target < 0 || static_cast<uint64_t>(target) >= size || static_cast<uint64_t>(target) == node) {
          throw std::logic_error("HNSW level zero edge is outside source ordinals");
        }
        const auto neighbor = static_cast<uint32_t>(target);
        if (discovery[neighbor] == kUnassigned) {
          discover(neighbor);
        } else if (active[neighbor]) {
          low[node] = std::min(low[node], discovery[neighbor]);
        }
        continue;
      }
      if (low[node] == discovery[node]) {
        uint32_t minimum = node;
        const auto component = static_cast<uint32_t>(result.minimum.size());
        uint32_t member;
        do {
          live();
          member = stack.back();
          stack.pop_back();
          active[member] = 0;
          result.membership[member] = component;
          minimum = std::min(minimum, member);
        } while (member != node);
        result.minimum.push_back(minimum);
      }
      frames.pop_back();
      if (!frames.empty()) {
        const auto parent = frames.back().node;
        low[parent] = std::min(low[parent], low[node]);
      }
    }
  }
  checkpoint();
  return result;
}

enum class BridgeKind : uint8_t { NONE, REPLACE_EXTERNAL, APPEND, EXISTS };

struct BridgePlan {
  BridgeKind kind = BridgeKind::NONE;
  uint32_t donor = kUnassigned;
  uint32_t slot = kUnassigned;
  double distance = 0;
};

void consider(BridgePlan& plan, BridgeKind kind, uint32_t donor, uint32_t slot, double distance) {
  if (kind > plan.kind || (kind == plan.kind &&
      (distance < plan.distance || (distance == plan.distance && donor < plan.donor)))) {
    plan = {kind, donor, slot, distance};
  }
}

}  // namespace

uint64_t connectivityScratchBytes(uint64_t count) {
  // Tarjan peak: discovery/low/membership/minimum/active/stack/frames.
  // Repair phase: memberships, minima, component order, next and bridge plans.
  // The two phases do not retain each other's transient DFS arrays.
  constexpr uint64_t kTarjanBytes = 5 * sizeof(uint32_t) + sizeof(uint8_t) + sizeof(DfsFrame);
  constexpr uint64_t kRepairBytes = 4 * sizeof(uint32_t) + sizeof(BridgePlan);
  return count * std::max(kTarjanBytes, kRepairBytes);
}

void ensureLevelZeroConnectivity(LevelGraph& graph, size_t maximum, const VertexDistance& distance,
    const std::function<void()>& checkpoint) {
  auto& owner = *graph.get_allocator().resource();
  if (graph.empty() || graph.size() >= kUnassigned || maximum == 0 || maximum >= kUnassigned) {
    throw std::invalid_argument("HNSW connectivity requires a non-empty bounded graph");
  }
  checkpoint();
  const auto count = static_cast<uint32_t>(graph.size());
  {
    const auto components = stronglyConnectedComponents(graph, maximum, owner, checkpoint);
    if (components.minimum.size() <= 1) return; // Connected builds retain exactly their original edges.
    const auto component_count = static_cast<uint32_t>(components.minimum.size());
    resource::OwnerVector<uint32_t> order(&owner);
    order.reserve(component_count);
    for (uint32_t node = 0; node < count; ++node) {
      if ((node % 256) == 0) checkpoint();
      const auto component = components.membership[node];
      if (components.minimum[component] == node) order.push_back(component);
    }
    resource::OwnerVector<uint32_t> next(component_count, &owner);
    for (uint32_t index = 0; index < component_count; ++index) {
      if ((index % 256) == 0) checkpoint();
      next[order[index]] = order[(index + 1) % component_count];
    }
    resource::OwnerVector<BridgePlan> plans(component_count, &owner);
    for (uint32_t node = 0; node < count; ++node) {
      checkpoint();
      const auto component = components.membership[node];
      auto& plan = plans[component];
      if (plan.kind == BridgeKind::EXISTS) continue;
      const auto successor = next[component];
      const auto target = components.minimum[successor];
      const auto& edges = graph[node][0];
      uint32_t external = kUnassigned;
      for (uint32_t slot = 0; slot < edges.size(); ++slot) {
        const auto neighbor_component = components.membership[static_cast<size_t>(edges[slot])];
        if (neighbor_component == successor) {
          plan.kind = BridgeKind::EXISTS;
          break;
        }
        // Construction keeps each adjacency sorted by metric distance then
        // ordinal; the final external edge is the least preferred removable arc.
        if (neighbor_component != component) external = slot;
      }
      if (plan.kind == BridgeKind::EXISTS) continue;
      const auto kind = edges.size() < maximum ? BridgeKind::APPEND
          : external != kUnassigned ? BridgeKind::REPLACE_EXTERNAL : BridgeKind::NONE;
      if (kind == BridgeKind::NONE || kind < plan.kind) continue;
      const auto bridgeDistance = distance(node, target);
      if (!std::isfinite(bridgeDistance)) throw std::logic_error("Non-finite HNSW bridge distance");
      consider(plan, kind, node, external, bridgeDistance);
    }
    const bool needs_backbone = std::any_of(plans.begin(), plans.end(), [](const auto& plan) {
      return plan.kind == BridgeKind::NONE;
    });
    if (!needs_backbone) {
      // A cycle among the original strongly connected components. Replacing
      // only external edges preserves all within-component paths.
      for (uint32_t component = 0; component < component_count; ++component) {
        if ((component % 256) == 0) checkpoint();
        const auto& plan = plans[component];
        if (plan.kind == BridgeKind::EXISTS) continue;
        auto& edges = graph[plan.donor][0];
        const auto target = components.minimum[next[component]];
        if (plan.kind == BridgeKind::APPEND) edges.push_back(target);
        else edges[plan.slot] = target;
      }
    } else {
      // A saturated closed component can have no provably removable internal
      // edge. In that exceptional shape a deterministic directed backbone
      // reserves one existing degree slot per node; it provides strong
      // reachability from every possible upper-layer descent entry.
      for (uint32_t node = 0; node < count; ++node) {
        if ((node % 256) == 0) checkpoint();
        const auto target = static_cast<int64_t>((node + 1) % count);
        auto& edges = graph[node][0];
        if (std::find(edges.begin(), edges.end(), target) != edges.end()) continue;
        if (edges.size() < maximum) edges.push_back(target);
        else edges.back() = target;
      }
    }
  }
  if (stronglyConnectedComponents(graph, maximum, owner, checkpoint).minimum.size() != 1) {
    throw std::logic_error("HNSW level zero connectivity repair did not converge");
  }
}

}  // namespace pangrova::vector::hnsw::detail
