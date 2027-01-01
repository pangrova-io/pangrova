// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <bit>
#include <filesystem>
#include <fstream>
#include <set>
#include <vector>

#include "TestTempDirectory.h"
#include "vector/diskann/DiskAnnBuilder.h"
#include "engine/resource/artifact/cache/ParsedArtifactCache.h"
#include "vector/diskann/DiskAnnIndexCache.h"

namespace pangrova::vector::diskann::test {
namespace {

void writeLittleEndian(std::ostream& output, uint64_t value, size_t bytes) {
  for (size_t offset = 0; offset < bytes; ++offset) {
    output.put(static_cast<char>((value >> (8 * offset)) & 0xffU));
  }
}

void writeHistoricalGraph(const std::filesystem::path& path, bool connected) {
  std::ofstream output(path, std::ios::binary);
  // Historical v2 representation: four vertices, dim=2, medoid=0,
  // maxDegree=1, one subvector, two centers and ample declared footprint.
  for (uint64_t field : std::array<uint64_t, 8>{
      0x56414D414E410002ULL, 4, 2, 0, 1, 1, 1, 1 << 20}) {
    writeLittleEndian(output, field, 8);
  }
  // 0 -> 1; 2 -> 3. Only a connected version also has 1 -> 2.
  auto edge = [&](uint64_t node) {
    writeLittleEndian(output, 1, 4);
    writeLittleEndian(output, node, 8);
    writeLittleEndian(output, std::bit_cast<uint32_t>(1.0f), 4);
  };
  edge(1);
  if (connected) edge(2);
  else writeLittleEndian(output, 0, 4);
  edge(3);
  writeLittleEndian(output, 0, 4);
  for (float center : {0.0f, 0.0f, 1.0f, 1.0f}) {
    writeLittleEndian(output, std::bit_cast<uint32_t>(center), 4);
  }
  for (uint8_t code : {0, 0, 1, 1}) writeLittleEndian(output, code, 1);
  output.flush();
  ASSERT_TRUE(output.good());
}

TEST(VamanaConnectivityTest, HistoricalReachableGraphRemainsReadableDisconnectedGraphIsNotAdmitted) {
  pangrova::test::TestTempDirectory directory;
  auto connected = directory.path() / "connected-v2.graph";
  auto disconnected = directory.path() / "disconnected-v2.graph";
  writeHistoricalGraph(connected, true);
  writeHistoricalGraph(disconnected, false);
  VamanaConfig config;
  config.dimension = 2;
  auto reserve = VamanaIndex::residentBytesFromDisk(connected.string(), 2);
  ASSERT_TRUE(reserve.has_value());
  VamanaIndex graph(config, connected.string());
  EXPECT_FALSE(graph.loadFromDisk(connected.string(), *reserve - 1));
  ASSERT_TRUE(graph.loadFromDisk(connected.string(), *reserve));
  std::set<int64_t> visited;
  const std::array<float, 2> query{0, 0};
  auto result = graph.traverse(query.data(), 4, resource::standaloneHeapResource(), [] {},
      [&](int64_t node, float) { visited.insert(node); });
  EXPECT_EQ(visited, (std::set<int64_t>{0, 1, 2, 3}));
  EXPECT_EQ(result.expanded, 4);

  auto rejectedReserve = VamanaIndex::residentBytesFromDisk(disconnected.string(), 2);
  ASSERT_TRUE(rejectedReserve.has_value());
  VamanaIndex rejected(config, disconnected.string());
  EXPECT_FALSE(rejected.loadFromDisk(disconnected.string(), *rejectedReserve));

  if (pangrova::resource::ParsedArtifactCache::instance().enabled()) {
    pangrova::resource::ParsedArtifactCache::instance().shutdown();
  }
  pangrova::resource::ParsedArtifactCache::instance().configure(*rejectedReserve);
  EXPECT_EQ(DiskAnnIndexCache::instance().getOrLoad(disconnected.string(), 2), nullptr);
  EXPECT_EQ(pangrova::resource::ParsedArtifactCache::instance().reservedBytes(), 0);
  EXPECT_EQ(pangrova::resource::ParsedArtifactCache::instance().usedBytes(), 0);
  pangrova::resource::ParsedArtifactCache::instance().shutdown();
}

TEST(VamanaConnectivityTest, FullBudgetCanReachEverySourceRowEvenAtDegreeOne) {
  pangrova::test::TestTempDirectory directory;
  // Separate clusters with internal duplicates stress both robust pruning
  // and the degree-one case where every added bridge must preserve the tree.
  constexpr int n = 256, d = 4;
  std::vector<float> values(n * d);
  for (int row = 0; row < n; ++row) {
    for (int column = 0; column < d; ++column) {
      values[row * d + column] = static_cast<float>((row % 8) * 100 + column * 2);
    }
  }
  for (int degree : {1, 4, 16}) {
    VamanaConfig policy;
    policy.maxDegree = degree;
    policy.searchListSize = std::max(degree, 32);
    policy.pqSubvectors = 2;
    policy.pqBitsPerCode = 3;
    const auto path = directory.path() / ("degree-" + std::to_string(degree));
    DiskAnnBuilder(policy).buildFromVectors(values.data(), n, d, path.string());
    VamanaIndex graph(policy, path.string());
    auto reserve = VamanaIndex::residentBytesFromDisk(path.string(), d);
    ASSERT_TRUE(reserve.has_value());
    ASSERT_TRUE(graph.loadFromDisk(path.string(), *reserve)); // Reader also enforces maxDegree.
    std::set<int64_t> seen;
    auto result = graph.traverse(values.data(), n, resource::standaloneHeapResource(), [] {},
        [&](int64_t node, float) { EXPECT_TRUE(seen.insert(node).second); });
    EXPECT_EQ(result.expanded, n);
    EXPECT_EQ(seen.size(), n);
    EXPECT_TRUE(result.frontier_exhausted);
  }
}

}  // namespace
}  // namespace pangrova::vector::diskann::test
