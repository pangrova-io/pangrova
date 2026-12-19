// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.
#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <random>
#include <cstdint>
#include <fstream>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>

#include "TestTempDirectory.h"
#include "engine/velox/plan/ArtifactInputMemory.h"
#include "vector/hnsw/HnswConnectivity.h"
#include "vector/ann/BinaryIndexIo.h"
#include "vector/hnsw/HnswIndex.h"

namespace pangrova::vector::hnsw::test {
namespace {

using detail::LevelGraph;

LevelGraph makeGraph(std::initializer_list<std::initializer_list<std::initializer_list<int64_t>>> rows) {
  auto* owner = &resource::standaloneHeapResource();
  LevelGraph graph(owner);
  for (const auto row : rows) {
    auto& levels = graph.emplace_back(owner);
    for (const auto level : row) levels.emplace_back(level.begin(), level.end(), owner);
  }
  return graph;
}
const detail::VertexDistance kDistance = [](uint32_t left, uint32_t right) {
  return static_cast<double>(left > right ? left - right : right - left);
};

void sortLevelZero(LevelGraph& graph) {
  for (uint32_t node = 0; node < graph.size(); ++node) {
    auto& edges = graph[node][0];
    std::sort(edges.begin(), edges.end(), [&](int64_t left, int64_t right) {
      const auto a = kDistance(node, left), b = kDistance(node, right);
      return a == b ? left < right : a < b;
    });
  }
}

// Independent forward/reverse graph oracle; does not use Tarjan or repair state.
void verifyConnectivity(const LevelGraph& graph, size_t maximum) {
  std::vector<std::vector<uint32_t>> reverse(graph.size());
  for (uint32_t node = 0; node < graph.size(); ++node) {
    ASSERT_LE(graph[node][0].size(), maximum);
    const std::set<int64_t> unique(graph[node][0].begin(), graph[node][0].end());
    ASSERT_EQ(unique.size(), graph[node][0].size());
    ASSERT_FALSE(unique.contains(node));
    for (auto edge : graph[node][0]) {
      ASSERT_GE(edge, 0);
      ASSERT_LT(static_cast<size_t>(edge), graph.size());
      reverse[edge].push_back(node);
    }
  }
  for (bool backwards : {false, true}) {
    std::vector<bool> seen(graph.size(), false);
    std::vector<uint32_t> order{0};
    seen[0] = true;
    auto visit = [&](uint32_t target) {
      if (!seen[target]) {
        seen[target] = true;
        order.push_back(target);
      }
    };
    for (size_t index = 0; index < order.size(); ++index) {
      if (backwards) {
        for (auto target : reverse[order[index]]) visit(target);
      } else {
        for (auto target : graph[order[index]][0]) visit(static_cast<uint32_t>(target));
      }
    }
    EXPECT_EQ(order.size(), graph.size());
  }
}

size_t newEdges(const LevelGraph& before, const LevelGraph& after) {
  size_t count = 0;
  for (size_t node = 0; node < before.size(); ++node) {
    for (auto edge : after[node][0]) {
      count += std::find(before[node][0].begin(), before[node][0].end(), edge) == before[node][0].end();
    }
    EXPECT_EQ(before[node].size(), after[node].size());
    for (size_t level = 1; level < before[node].size(); ++level) {
      EXPECT_EQ(before[node][level], after[node][level]);
    }
  }
  return count;
}

TEST(HnswConnectivityTest, HealthyGraphIsUnchangedAndMissingInboundNeedsOneBridge) {
  auto graph = makeGraph({{{1}, {1}}, {{2}, {0}}, {{0}}, {{0}}});
  sortLevelZero(graph);
  const auto before = graph;
  detail::ensureLevelZeroConnectivity(graph, 4, kDistance);
  verifyConnectivity(graph, 4);
  EXPECT_EQ(newEdges(before, graph), 1);
  const auto repaired = graph;
  detail::ensureLevelZeroConnectivity(graph, 4, kDistance);
  EXPECT_EQ(graph, repaired);
}

TEST(HnswConnectivityTest, SaturatedComponentsKeepAFullDegreeBoundAndAllHigherLayers) {
  auto* owner = &resource::standaloneHeapResource();
  LevelGraph graph(owner);
  for (int64_t row = 0; row < 10; ++row) {
    auto& levels = graph.emplace_back(owner);
    levels.emplace_back(owner);
    levels.emplace_back(owner);
  }
  for (int64_t node = 0; node < 10; ++node) {
    for (int64_t target = 0; target < 10; ++target) {
      if (node != target && node / 5 == target / 5) graph[node][0].push_back(target);
    }
    graph[node][1] = {(node + 1) % 10};
  }
  sortLevelZero(graph);
  const auto before = graph;
  detail::ensureLevelZeroConnectivity(graph, 4, kDistance);
  verifyConnectivity(graph, 4);
  EXPECT_EQ(newEdges(before, graph), 2);
}

TEST(HnswConnectivityTest, ExternalReplacementCannotDiscardInternalPaths) {
  auto graph = makeGraph({{{1, 4}}, {{0, 5}}, {{3, 4}}, {{2, 5}}, {{5}}, {{4}}});
  sortLevelZero(graph);
  const auto before = graph;
  detail::ensureLevelZeroConnectivity(graph, 2, kDistance);
  verifyConnectivity(graph, 2);
  EXPECT_EQ(newEdges(before, graph), 2);
  for (uint32_t node = 0; node < graph.size(); ++node) {
    EXPECT_NE(std::find(graph[node][0].begin(), graph[node][0].end(), node ^ 1U), graph[node][0].end());
  }
}

std::string bytes(const std::string& path) {
  std::ifstream input(path, std::ios::binary);
  return {std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
}

TEST(HnswConnectivityTest, PersistedEqualDistanceGraphReachesAllOrdinalsAndRebuildOwnsNewEdges) {
  pangrova::test::TestTempDirectory directory;
  constexpr int64_t count = 128, dimension = 16, connections = 2, ef = 8;
  std::vector<float> tied(count * dimension), first(count * dimension);
  for (int64_t row = 0; row < count; ++row) {
    for (int64_t dim = 0; dim < dimension; ++dim) {
      tied[row * dimension + dim] = static_cast<float>(dim) * 0.125F;
      first[row * dimension + dim] = static_cast<float>((row + dim) % 17);
    }
  }
  const auto grant = HnswIndex::estimatePeakBuildBytes(count, dimension, connections, ef);
  const HnswConfig config{dimension, connections, ef, DistanceMetric::L2};
  HnswIndex reused(config), fresh(config);
  EXPECT_THROW(fresh.build(tied.data(), count, dimension, grant - 1), std::runtime_error);
  reused.build(first.data(), count, dimension, grant);
  reused.build(tied.data(), count, dimension, grant);
  fresh.build(tied.data(), count, dimension, grant);
  const auto firstPath = (directory.path() / "reused.graph").string();
  const auto secondPath = (directory.path() / "fresh.graph").string();
  ASSERT_TRUE(reused.save(firstPath));
  ASSERT_TRUE(fresh.save(secondPath));
  EXPECT_EQ(bytes(firstPath), bytes(secondPath));
  HnswIndex reopened(config);
  ASSERT_TRUE(reopened.load(secondPath, std::numeric_limits<uint64_t>::max()));
  auto found = reopened.search(tied.data(), count, count);
  ASSERT_EQ(found.size(), count);
  for (int64_t node = 0; node < count; ++node) {
    EXPECT_EQ(found[node].node_id, node);
    EXPECT_EQ(found[node].distance, 0.0);
  }
}

TEST(HnswConnectivityTest, WidthOneBreaksResultTiesWithoutExpandingMoreGraphNodes) {
  pangrova::test::TestTempDirectory directory;
  constexpr int64_t count = 512, dimension = 8, connections = 8, construction = 32;
  std::vector<float> tied(count * dimension);
  for (int64_t row = 0; row < count; ++row) {
    for (int64_t column = 0; column < dimension; ++column) {
      tied[row * dimension + column] = static_cast<float>(column) * 0.125F;
    }
  }
  HnswConfig config{dimension, connections, construction, DistanceMetric::L2};
  HnswIndex built(config);
  const auto grant = HnswIndex::estimatePeakBuildBytes(count, dimension, connections, construction);
  built.build(tied.data(), count, dimension, grant);
  const auto path = (directory.path() / "tied.graph").string();
  ASSERT_TRUE(built.save(path));
  HnswIndex reopened(config);
  ASSERT_TRUE(reopened.load(path, grant));

  // Independently inspect this normally produced artifact. At ef=1 every
  // distance ties so the strict original frontier expands only its entry.
  // The exact observed cohort consists of the entry and its level-0 edges.
  std::ifstream input(path, std::ios::binary);
  uint64_t magic, persistedCount, persistedDimension, persistedConnections, metric, entry;
  uint32_t maximumLevel;
  ASSERT_TRUE(ann::readUint64(input, magic) && ann::readUint64(input, persistedCount) &&
      ann::readUint64(input, persistedDimension) && ann::readUint64(input, persistedConnections) &&
      ann::readUint64(input, metric) && ann::readUint64(input, entry) && ann::readUint32(input, maximumLevel));
  ASSERT_EQ(persistedCount, count);
  ASSERT_EQ(persistedDimension, dimension);
  ASSERT_EQ(persistedConnections, connections);
  ASSERT_EQ(metric, static_cast<uint64_t>(DistanceMetric::L2));
  input.seekg(static_cast<std::streamoff>(count * dimension * sizeof(float)), std::ios::cur);
  int64_t expected = static_cast<int64_t>(entry);
  size_t expectedCheckpoints = 3; // search opening, one layer-0 expansion, closing
  for (uint64_t node = 0; node < persistedCount; ++node) {
    uint32_t levels;
    ASSERT_TRUE(ann::readUint32(input, levels));
    for (uint32_t level = 0; level <= levels; ++level) {
      uint32_t degree;
      ASSERT_TRUE(ann::readUint32(input, degree));
      std::vector<int64_t> neighbors(degree);
      ASSERT_TRUE(ann::readLittleEndianArray<int64_t>(input, neighbors));
      if (node != entry) continue;
      expectedCheckpoints += degree + (level > 0 ? 1 : 0);
      if (level == 0) {
        for (const auto neighbor : neighbors) expected = std::min(expected, neighbor);
      }
    }
  }
  ASSERT_LT(expected, static_cast<int64_t>(entry));
  ASSERT_GT(maximumLevel, 0);
  pangrova::velox::ArtifactInputMemory owner(resource::standaloneHeapResource(), 1 << 20);
  size_t observed = 0;
  {
    const auto result = reopened.search(tied.data(), 1, 1, owner, [&] { ++observed; });
    ASSERT_EQ(result.size(), 1);
    EXPECT_EQ(result.front().node_id, expected);
    EXPECT_DOUBLE_EQ(result.front().distance, 0.0);
  }
  EXPECT_EQ(observed, expectedCheckpoints);
  EXPECT_EQ(owner.liveBytes(), 0);
}

TEST(HnswConnectivityTest, TaskOwnedBuildConnectivityAndReopenKeepExactGraphAndRank) {
  pangrova::test::TestTempDirectory directory;
  constexpr int64_t count = 1024, dimension = 32, connections = 8, ef = 64;
  const auto grant = HnswIndex::estimatePeakBuildBytes(count, dimension, connections, ef);
  std::mt19937 random(211);
  for (const auto metric : {DistanceMetric::L2, DistanceMetric::COSINE, DistanceMetric::INNER_PRODUCT}) {
    pangrova::velox::ArtifactInputMemory owner(resource::standaloneHeapResource(), grant);
    {
      resource::OwnerVector<float> source(count * dimension, &owner);
      for (auto& value : source) {
        value = static_cast<float>(static_cast<int64_t>(random() % 20001) - 10000) / 10000.0F;
      }
      const auto retained = owner.liveBytes();
      const HnswConfig config{dimension, connections, ef, metric};
      const auto path = (directory.path() / "task-owned.graph").string();
      const auto baseline = (directory.path() / "standalone.graph").string();
      std::vector<HnswCandidate> expected;
      {
        HnswIndex standalone(config);
        standalone.build(source.data(), count, dimension);
        ASSERT_TRUE(standalone.save(baseline));
        expected = standalone.search(source.data() + dimension * 17, 32, ef);
      }
      {
        HnswIndex index(config, owner);
        size_t checkpoints = 0;
        const auto checkpoint = [&] { ++checkpoints; };
        index.build(source.data(), count, dimension, grant, retained, checkpoint);
        EXPECT_EQ(owner.liveBytes(), retained + index.memoryBytes() - sizeof(HnswIndex));
        EXPECT_GT(owner.peakBytes(), owner.liveBytes());
        EXPECT_LE(owner.peakBytes(), grant);
        EXPECT_GT(checkpoints, count);
        const auto before = checkpoints;
        ASSERT_TRUE(index.save(path, checkpoint));
        EXPECT_GT(checkpoints, before + count);
        EXPECT_EQ(bytes(path), bytes(baseline));
      }
      EXPECT_EQ(owner.liveBytes(), retained);
      const auto resident = HnswIndex::residentBytesFromDisk(path, dimension);
      ASSERT_TRUE(resident.has_value());
      HnswIndex reopened(config, owner);
      ASSERT_TRUE(reopened.load(path, *resident));
      EXPECT_EQ(reopened.memoryBytes(), *resident);
      EXPECT_EQ(owner.liveBytes(), retained + reopened.memoryBytes() - sizeof(HnswIndex));
      const auto rank = reopened.search(source.data() + dimension * 17, 32, ef);
      ASSERT_EQ(rank.size(), expected.size());
      for (size_t i = 0; i < rank.size(); ++i) {
        EXPECT_EQ(rank[i].node_id, expected[i].node_id);
        EXPECT_EQ(std::bit_cast<uint64_t>(rank[i].distance),
                  std::bit_cast<uint64_t>(expected[i].distance));
      }
    }
    EXPECT_EQ(owner.liveBytes(), 0);
  }
}

TEST(HnswConnectivityTest, DistanceReusePreservesDeterministicGraphsAndMetricQueries) {
  pangrova::test::TestTempDirectory directory;
  constexpr int64_t count = 128, dimension = 64, connections = 8, ef = 32;
  std::vector<float> vectors(count * dimension);
  for (int64_t row = 0; row < count; ++row) {
    for (int64_t d = 0; d < dimension; ++d) {
      // Ordinary equal and distinct edges, including deterministic score ties.
      vectors[row * dimension + d] = static_cast<float>(((row / 2 + 3) * (d + 7) % 101) - 50) / 17;
    }
  }
  const auto grant = HnswIndex::estimatePeakBuildBytes(count, dimension, connections, ef);
  for (const auto metric : {DistanceMetric::L2, DistanceMetric::COSINE, DistanceMetric::INNER_PRODUCT}) {
    const HnswConfig config{dimension, connections, ef, metric};
    HnswIndex first(config), second(config), reopened(config);
    first.build(vectors.data(), count, dimension, grant);
    second.build(vectors.data(), count, dimension, grant);
    const auto first_path = (directory.path() / "first.graph").string();
    const auto second_path = (directory.path() / "second.graph").string();
    ASSERT_TRUE(first.save(first_path));
    ASSERT_TRUE(second.save(second_path));
    EXPECT_EQ(bytes(first_path), bytes(second_path));
    ASSERT_TRUE(reopened.load(first_path, grant));
    for (int64_t row : {int64_t{0}, int64_t{27}, count - 1}) {
      const auto expected = first.search(vectors.data() + row * dimension, 16, ef);
      const auto actual = reopened.search(vectors.data() + row * dimension, 16, ef);
      ASSERT_EQ(actual.size(), expected.size());
      for (size_t i = 0; i < actual.size(); ++i) {
        EXPECT_EQ(actual[i].node_id, expected[i].node_id);
        EXPECT_EQ(actual[i].distance, expected[i].distance);
      }
    }
  }
}

}  // namespace
}  // namespace pangrova::vector::hnsw::test
