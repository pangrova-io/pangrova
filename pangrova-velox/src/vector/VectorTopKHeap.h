// VectorTopKHeap: Bounded max-heap for Top-K nearest neighbor accumulation.
//
// Maintains the K smallest distances seen so far using a max-heap.
// The heap root always holds the WORST (distance, then row identity) of the current
// K best candidates, enabling O(1) threshold comparison and O(log K) insert.
//
// Thread-safe: not thread-safe — callers must synchronize.
// Placement: vector/ — Native vector index computation components.
#pragma once

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <stdexcept>
#include <utility>
#include <vector>

namespace pangrova::vector {

struct ScoredRow {
  int64_t rowId;
  double distance;
};

template <typename Allocator>
class AllocatedVectorTopKHeap final {
 public:
  explicit AllocatedVectorTopKHeap(size_t k, const Allocator& allocator = Allocator{})
      : k_(k), heap_(allocator) {
    if (k_ == 0) {
      throw std::invalid_argument("Vector Top-K limit must be positive");
    }
    heap_.reserve(k_);
  }

  // rowId is the canonical row identity for this heap's domain (ordinary
  // ordinal for a vector scan; signed physical position for artifact rescore).
  void push(int64_t rowId, double distance) {
    if (rowId < 0 || !std::isfinite(distance)) {
      throw std::invalid_argument("Vector Top-K requires a valid row identity and finite distance");
    }
    const ScoredRow candidate{rowId, distance};
    if (heap_.size() < k_) {
      heap_.push_back(candidate);
      std::push_heap(heap_.begin(), heap_.end(), cmp_);
    } else if (cmp_(candidate, heap_.front())) {
      std::pop_heap(heap_.begin(), heap_.end(), cmp_);
      heap_.back() = candidate;
      std::push_heap(heap_.begin(), heap_.end(), cmp_);
    }
  }

  double threshold() const {
    if (heap_.size() < k_) {
      return std::numeric_limits<double>::max();
    }
    return heap_.front().distance;
  }

  bool full() const { return heap_.size() >= k_; }

  size_t size() const { return heap_.size(); }

  std::vector<ScoredRow, Allocator> drainSorted() {
    std::sort_heap(heap_.begin(), heap_.end(), cmp_);
    auto result = std::move(heap_);
    heap_.clear();
    return result;
  }

 private:
  size_t k_;
  std::vector<ScoredRow, Allocator> heap_;

  struct CanonicalRankLess {
    bool operator()(const ScoredRow& a, const ScoredRow& b) const {
      return a.distance < b.distance ||
          (a.distance == b.distance && a.rowId < b.rowId);
    }
  };

  static constexpr CanonicalRankLess cmp_{};
};

using VectorTopKHeap = AllocatedVectorTopKHeap<std::allocator<ScoredRow>>;

}  // namespace pangrova::vector
