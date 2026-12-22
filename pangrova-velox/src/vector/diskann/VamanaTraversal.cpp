#include "vector/diskann/VamanaGraph.h"

#include <algorithm>
#include <cmath>
#include <queue>
#include <stdexcept>
#include <unordered_set>
#include <vector>

namespace pangrova::vector::diskann {
namespace {

struct FrontierEntry {
  int64_t node;
  float distance;
  bool operator>(const FrontierEntry& other) const {
    return distance == other.distance ? node > other.node
                                      : distance > other.distance;
  }
};

}  // namespace

GraphTraversalStats VamanaIndex::traverse(
    const float* query,
    uint64_t max_expanded,
    pangrova::resource::OwnerMemoryResource& resource,
    const std::function<void()>& checkpoint,
    const std::function<void(int64_t, float)>& visitor) const {
  if (!query || !checkpoint || !visitor || max_expanded == 0 ||
      numVectors_ <= 0 || medoid_ < 0 || medoid_ >= numVectors_) {
    throw std::invalid_argument("Vamana traversal requires valid query and bounded work");
  }
  for (int64_t channel = 0; channel < dimension(); ++channel) {
    if (!std::isfinite(query[channel])) {
      throw std::invalid_argument("Vamana query contains a non-finite value");
    }
  }
  std::priority_queue<
      FrontierEntry, pangrova::resource::OwnerVector<FrontierEntry>, std::greater<>> frontier(
          std::greater<>{}, pangrova::resource::OwnerVector<FrontierEntry>(&resource));
  pangrova::resource::OwnerUnorderedSet<int64_t> visited(&resource);
  auto enqueue = [&](int64_t node) {
    if (node < 0 || node >= numVectors_) {
      throw std::runtime_error("Vamana neighbor is outside the immutable graph");
    }
    if (!visited.emplace(node).second) {
      return;
    }
    const auto* code = pqCodes_.data() +
        static_cast<size_t>(node) * static_cast<size_t>(pqCodeSize_);
    const float distance = computePQDistance(code, query);
    if (!std::isfinite(distance)) {
      throw std::runtime_error("Vamana navigation distance is not finite");
    }
    frontier.push({node, distance});
  };
  checkpoint();
  enqueue(medoid_);
  GraphTraversalStats stats;
  while (!frontier.empty() && stats.expanded < max_expanded) {
    checkpoint();
    const auto candidate = frontier.top();
    frontier.pop();
    ++stats.expanded;
    visitor(candidate.node, candidate.distance);
    for (const auto& neighbor : adjList_.at(static_cast<size_t>(candidate.node))) {
      checkpoint();
      enqueue(neighbor.nodeId);
    }
  }
  checkpoint();
  stats.frontier_exhausted = frontier.empty();
  return stats;
}

pangrova::resource::OwnerVector<SearchResult> VamanaIndex::searchCandidates(
    const float* query,
    uint64_t candidate_limit,
    uint64_t max_expanded,
    pangrova::resource::OwnerMemoryResource& resource,
    const std::function<void()>& checkpoint) const {
  if (candidate_limit == 0 || max_expanded == 0 || numVectors_ <= 0 || !query || !checkpoint) {
    throw std::invalid_argument("Vamana candidate selection requires bounded work");
  }
  checkpoint();
  const auto count = std::min({candidate_limit, max_expanded, static_cast<uint64_t>(numVectors_)});
  pangrova::resource::OwnerVector<SearchResult> best(&resource);
  if (count > best.max_size()) throw std::bad_alloc();
  best.reserve(static_cast<size_t>(count));
  const auto better = [](const SearchResult& left, const SearchResult& right) {
    return left.distance == right.distance ? left.nodeId < right.nodeId : left.distance < right.distance;
  };
  traverse(query, max_expanded, resource, checkpoint, [&](int64_t node, float distance) {
    SearchResult candidate{node, distance};
    if (best.size() < count) {
      best.push_back(candidate);
      std::push_heap(best.begin(), best.end(), better);
    } else if (better(candidate, best.front())) {
      std::pop_heap(best.begin(), best.end(), better);
      best.back() = candidate;
      std::push_heap(best.begin(), best.end(), better);
    }
  });
  std::sort(best.begin(), best.end(), better);
  checkpoint();
  return best;
}

}  // namespace pangrova::vector::diskann
