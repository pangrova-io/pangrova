#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <limits>
#include <random>
#include <stdexcept>
#include <vector>

#include "engine/resource/OwnerMemoryResource.h"
#include "vector/diskann/VamanaGraph.h"

namespace pangrova::vector::diskann::test {
namespace {

class CountingResource final : public resource::OwnerMemoryResource {
 public:
  explicit CountingResource(size_t limit = std::numeric_limits<size_t>::max()) : limit_(limit) {}
  size_t used() const { return used_; }
  size_t peak() const { return peak_; }

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    if (bytes > limit_ - used_) throw std::bad_alloc();
    auto* pointer = resource::standaloneHeapResource().allocate(bytes, alignment);
    used_ += bytes;
    peak_ = std::max(used_, peak_);
    return pointer;
  }

  void do_deallocate(void* pointer, size_t bytes, size_t alignment) override {
    resource::standaloneHeapResource().deallocate(pointer, bytes, alignment);
    used_ -= bytes;
  }

  bool do_is_equal(const resource::OwnerMemoryResource& other) const noexcept override {
    return this == &other;
  }

  size_t limit_, used_ = 0, peak_ = 0;
};

bool better(const SearchResult& left, const SearchResult& right) {
  return left.distance == right.distance ? left.nodeId < right.nodeId : left.distance < right.distance;
}

TEST(VamanaCandidateSearchTest, BoundedHeapMatchesFullObservedTraversalAndReleasesAllWork) {
  constexpr size_t kRows = 512;
  constexpr size_t kDimension = 16;
  std::array<float, kRows * kDimension> vectors{};
  std::mt19937 random(20260417);
  for (auto& value : vectors) value = static_cast<float>(random() % 2000) / 1000.0f;
  VamanaConfig config;
  config.maxDegree = 12;
  config.searchListSize = 64;
  config.pqSubvectors = 4;
  config.pqBitsPerCode = 4;
  VamanaIndex graph(config, "");
  graph.build(vectors.data(), kRows, kDimension);
  for (uint64_t budget : {1, 13, 128, 512}) {
    for (const auto keep : {1, 7, 30}) {
      CountingResource reference;
      resource::OwnerVector<SearchResult> expected(&reference);
      auto probe = vectors.data() + 3 * kDimension;
      graph.traverse(probe, budget, reference, [] {}, [&](auto node, auto distance) {
        expected.push_back({node, distance});
      });
      std::sort(expected.begin(), expected.end(), better);
      expected.resize(std::min(expected.size(), static_cast<size_t>(keep)));
      CountingResource actual;
      {
        auto selected = graph.searchCandidates(probe, keep, budget, actual, [] {});
        ASSERT_EQ(selected.size(), expected.size());
        for (size_t i = 0; i < selected.size(); ++i) {
          EXPECT_EQ(selected[i].nodeId, expected[i].nodeId);
          EXPECT_EQ(selected[i].distance, expected[i].distance);
        }
        EXPECT_LE(selected.size(), static_cast<size_t>(keep));
      }
      EXPECT_EQ(actual.used(), 0);
    }
  }
  CountingResource cancelled;
  size_t checkpoints = 0;
  EXPECT_THROW(graph.searchCandidates(vectors.data(), 10, kRows, cancelled, [&] {
    if (++checkpoints == 25) throw std::runtime_error("cancelled");
  }), std::runtime_error);
  EXPECT_EQ(cancelled.used(), 0);
  CountingResource scarce(1);
  EXPECT_THROW(graph.searchCandidates(vectors.data(), 10, kRows, scarce, [] {}), std::bad_alloc);
  EXPECT_EQ(scarce.used(), 0);
}

}  // namespace
}  // namespace pangrova::vector::diskann::test
