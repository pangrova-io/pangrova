// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <fstream>
#include <limits>
#include <random>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "TestTempDirectory.h"
#include "capabilities/artifact/RowLocatorSidecar.h"
#include "capabilities/artifact/VectorCandidateRescorer.h"
#include "vector/ann/BinaryIndexIo.h"
#include "vector/hnsw/HnswIndex.h"
#include "vector/ivfpq/IvfPqIndex.h"

namespace pangrova::vector::test {
namespace {

class CountingSearchOwner final : public resource::OwnerMemoryResource {
 public:
  size_t live{0};
  size_t peak{0};

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    auto* pointer = resource::standaloneHeapResource().allocate(bytes, alignment);
    live += bytes;
    peak = std::max(peak, live);
    return pointer;
  }
  void do_deallocate(void* pointer, size_t bytes, size_t alignment) override {
    resource::standaloneHeapResource().deallocate(pointer, bytes, alignment);
    live -= bytes;
  }
  bool do_is_equal(const resource::OwnerMemoryResource& other) const noexcept override {
    return this == &other;
  }
};

constexpr int64_t kCount = 2048;
constexpr int64_t kDimension = 32;

template <typename Index>
void verifyOwnedSearch(const Index& index, int64_t exploration, DistanceMetric metric,
    std::span<const float> values, std::span<const uint64_t> positions,
    const std::string& raw, const std::string& locators) {
  for (int64_t row : {0, 17, 1023, 2047}) {
    const auto query = values.subspan(row * kDimension, kDimension);
    const auto expected = index.search(query.data(), 64, exploration);
    CountingSearchOwner owner;
    {
      size_t checkpoints = 0;
      const auto checkpoint = [&] { ++checkpoints; };
      auto actual = index.search(query.data(), 64, exploration, owner, checkpoint);
      ASSERT_EQ(actual.size(), expected.size());
      EXPECT_EQ(actual.get_allocator().resource(), &owner);
      EXPECT_GT(checkpoints, 2);
      EXPECT_GT(owner.peak, owner.live);
      EXPECT_GT(owner.live, 0);
      resource::OwnerVector<int64_t> nodes(&owner);
      std::vector<ScoredRow> exact;
      for (size_t i = 0; i < actual.size(); ++i) {
        EXPECT_EQ(actual[i].node_id, expected[i].node_id);
        EXPECT_EQ(std::bit_cast<uint64_t>(actual[i].distance),
                  std::bit_cast<uint64_t>(expected[i].distance));
        const int64_t node = actual[i].node_id;
        nodes.push_back(node);
        const auto vector = values.subspan(node * kDimension, kDimension);
        exact.push_back({static_cast<int64_t>(positions[node]),
            metricDistance(metric, query.data(), vector.data(), kDimension)});
      }
      std::sort(exact.begin(), exact.end(), [](const auto& left, const auto& right) {
        return left.distance < right.distance ||
            (left.distance == right.distance && left.rowId < right.rowId);
      });
      auto ranked = artifact::VectorCandidateRescorer::select(raw, locators, kCount,
          values.size_bytes(), std::move(nodes), query, metric, 16, owner, checkpoint);
      ASSERT_EQ(ranked.size(), std::min<size_t>(16, exact.size()));
      EXPECT_EQ(ranked.get_allocator().resource(), &owner);
      for (size_t i = 0; i < ranked.size(); ++i) {
        EXPECT_EQ(ranked[i].rowId, exact[i].rowId);
        EXPECT_EQ(std::bit_cast<uint64_t>(ranked[i].distance),
                  std::bit_cast<uint64_t>(exact[i].distance));
      }
    }
    EXPECT_EQ(owner.live, 0);
  }
}

TEST(AnnSearchOwnershipTest, ReopenedHnswAndIvfPqUseTaskScratchThroughExactRank) {
  pangrova::test::TestTempDirectory directory;
  std::mt19937 random(193);
  std::vector<float> values(kCount * kDimension);
  for (auto& value : values) {
    value = static_cast<float>(static_cast<int64_t>(random() % 20001) - 10000) / 10000.0F;
  }
  std::vector<uint64_t> positions(kCount);
  for (int64_t row = 0; row < kCount; ++row) {
    // Deliberately ordinary non-dense physical positions, not insertion IDs.
    positions[row] = static_cast<uint64_t>((row * 37) % kCount) * 2 + 1;
  }
  const auto raw = (directory.path() / "vectors.bin").string();
  const auto locators = (directory.path() / "locators.bin").string();
  {
    std::ofstream output(raw, std::ios::binary);
    for (float value : values) ann::writeFloat(output, value);
    ASSERT_TRUE(output.good());
  }
  artifact::RowLocatorSidecar::writePhysicalRowPositions(locators, positions);
  for (const auto metric : {DistanceMetric::L2, DistanceMetric::COSINE, DistanceMetric::INNER_PRODUCT}) {
    const hnsw::HnswConfig hnsw_config{kDimension, 16, 64, metric};
    hnsw::HnswIndex graph(hnsw_config);
    graph.build(values.data(), kCount, kDimension);
    const auto graph_path = (directory.path() / "graph.index").string();
    ASSERT_TRUE(graph.save(graph_path));
    hnsw::HnswIndex reopened_graph(hnsw_config);
    ASSERT_TRUE(reopened_graph.load(graph_path, std::numeric_limits<uint64_t>::max()));
    verifyOwnedSearch(reopened_graph, 96, metric, values, positions, raw, locators);

    const ivfpq::IvfPqConfig ivf_config{kDimension, 16, 8, 4, 3, 1024, metric};
    ivfpq::IvfPqIndex index(ivf_config);
    index.build(values.data(), kCount, kDimension);
    const auto index_path = (directory.path() / "ivfpq.index").string();
    ASSERT_TRUE(index.save(index_path));
    ivfpq::IvfPqIndex reopened_index(ivf_config);
    ASSERT_TRUE(reopened_index.load(index_path, std::numeric_limits<uint64_t>::max()));
    verifyOwnedSearch(reopened_index, 8, metric, values, positions, raw, locators);
  }
}

}  // namespace
}  // namespace pangrova::vector::test
