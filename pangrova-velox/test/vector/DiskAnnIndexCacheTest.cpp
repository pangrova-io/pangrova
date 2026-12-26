#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <barrier>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "TestTempDirectory.h"
#include "vector/diskann/DiskAnnBuilder.h"
#include "engine/resource/artifact/cache/ParsedArtifactCache.h"
#include "indexing/text/bm25/Bm25CorpusStatsCache.h"
#include "vector/diskann/DiskAnnIndexCache.h"
#include "vector/diskann/VamanaGraph.h"

namespace pangrova::vector::diskann::test {
namespace {

class DiskAnnIndexCacheTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (pangrova::resource::ParsedArtifactCache::instance().enabled()) {
      pangrova::resource::ParsedArtifactCache::instance().shutdown();
    }
  }

  void TearDown() override {
    if (pangrova::resource::ParsedArtifactCache::instance().enabled()) {
      pangrova::resource::ParsedArtifactCache::instance().shutdown();
    }
  }

  std::filesystem::path buildGraph(const std::string& name, float offset = 0) {
    const std::array<float, 16> vectors{
        offset + 0, 0, 0, 0,
        offset + 1, 0, 0, 0,
        offset + 2, 0, 0, 0,
        offset + 3, 0, 0, 0};
    VamanaConfig config;
    config.maxDegree = 2;
    config.searchListSize = 4;
    config.pqSubvectors = 2;
    config.pqBitsPerCode = 2;
    config.beamWidth = 2;
    auto path = directory_.path() / name;
    DiskAnnBuilder(config).buildFromVectors(
        vectors.data(), 4, 4, path.string());
    return path;
  }

  static uint64_t declaredBytes(const std::filesystem::path& path) {
    auto bytes = VamanaIndex::residentBytesFromDisk(path.string(), 4);
    EXPECT_TRUE(bytes.has_value());
    return bytes.value_or(0);
  }

  pangrova::test::TestTempDirectory directory_;
};

TEST_F(DiskAnnIndexCacheTest, RejectsGraphBeforeLoadWhenResidentQuotaIsTooSmall) {
  auto graph = buildGraph("quota.graph");
  const uint64_t required = declaredBytes(graph);
  ASSERT_GT(required, 1);
  pangrova::resource::ParsedArtifactCache::instance().configure(required - 1);

  EXPECT_EQ(
      DiskAnnIndexCache::instance().getOrLoad(graph.string(), 4), nullptr);
  EXPECT_EQ(pangrova::resource::ParsedArtifactCache::instance().size(), 0);
  EXPECT_EQ(pangrova::resource::ParsedArtifactCache::instance().usedBytes(), 0);
  EXPECT_EQ(pangrova::resource::ParsedArtifactCache::instance().reservedBytes(), 0);
}

TEST_F(DiskAnnIndexCacheTest, NeverEvictsPinnedGraphToAdmitAnotherGraph) {
  auto first_graph = buildGraph("first.graph");
  auto second_graph = buildGraph("second.graph", 10);
  const uint64_t capacity = std::max(
      declaredBytes(first_graph), declaredBytes(second_graph));
  pangrova::resource::ParsedArtifactCache::instance().configure(capacity);

  auto pinned = DiskAnnIndexCache::instance().getOrLoad(first_graph.string(), 4);
  ASSERT_NE(pinned, nullptr);
  EXPECT_EQ(
      DiskAnnIndexCache::instance().getOrLoad(second_graph.string(), 4), nullptr);
  EXPECT_EQ(pangrova::resource::ParsedArtifactCache::instance().size(), 1);

  pinned.reset();
  auto replacement =
      DiskAnnIndexCache::instance().getOrLoad(second_graph.string(), 4);
  ASSERT_NE(replacement, nullptr);
  EXPECT_EQ(pangrova::resource::ParsedArtifactCache::instance().size(), 1);
  EXPECT_LE(
      pangrova::resource::ParsedArtifactCache::instance().usedBytes(),
      pangrova::resource::ParsedArtifactCache::instance().capacityBytes());
}

TEST_F(DiskAnnIndexCacheTest, SharesResidentQuotaWithBm25CorpusStats) {
  const auto graph = buildGraph("shared.graph");
  const auto stats = (directory_.path() / "shared.stats").string();
  const auto term = std::string(4096, 'a');
  text::bm25::Bm25CorpusStats::writeShard(stats, 2, 2, {{term, 1}, {"beta", 1}});
  const auto graph_bytes = declaredBytes(graph);
  const auto stats_bytes = text::bm25::Bm25CorpusStats::residentBytesFromDisk(stats);
  ASSERT_GT(graph_bytes, 0u);
  ASSERT_GT(stats_bytes, graph_bytes);

  auto& parsed = resource::ParsedArtifactCache::instance();
  auto& graphs = DiskAnnIndexCache::instance();
  auto& corpus = text::bm25::Bm25CorpusStatsCache::instance();
  // Both formats fit alone but cannot occupy the shared quota together.
  parsed.configure(stats_bytes);
  auto graph_lease = graphs.getOrLoad(graph.string(), 4);
  ASSERT_NE(graph_lease, nullptr);
  const auto graph_resident = graph_lease->memoryBytes();
  EXPECT_EQ(parsed.usedBytes(), graph_resident);
  graphs.evict(graph.string());
  EXPECT_EQ(parsed.size(), 0u);
  EXPECT_EQ(parsed.usedBytes(), graph_resident);
  EXPECT_EQ(corpus.getOrLoad(stats), nullptr);
  graph_lease.reset();

  auto corpus_lease = corpus.getOrLoad(stats);
  ASSERT_NE(corpus_lease, nullptr);
  EXPECT_EQ(corpus_lease->documentFrequency(term), 1u);
  EXPECT_EQ(parsed.usedBytes(), stats_bytes);
  EXPECT_EQ(graphs.getOrLoad(graph.string(), 4), nullptr);
  corpus_lease.reset();
  auto replacement = graphs.getOrLoad(graph.string(), 4);
  ASSERT_NE(replacement, nullptr);

  // The process owner retires every lookup while honoring outstanding leases.
  parsed.shutdown();
  EXPECT_FALSE(parsed.enabled());
  EXPECT_EQ(parsed.size(), 0u);
  EXPECT_EQ(parsed.usedBytes(), graph_resident);
  EXPECT_EQ(replacement->dimension(), 4);
  replacement.reset();
  EXPECT_EQ(parsed.usedBytes(), 0u);
  EXPECT_EQ(parsed.reservedBytes(), 0u);
}

TEST_F(DiskAnnIndexCacheTest, CoalescesConcurrentLoadsForTheSameGraph) {
  auto graph = buildGraph("coalesced.graph");
  pangrova::resource::ParsedArtifactCache::instance().configure(declaredBytes(graph));
  constexpr size_t kThreads = 12;
  std::barrier start(static_cast<std::ptrdiff_t>(kThreads));
  std::array<std::shared_ptr<VamanaIndex>, kThreads> results;
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (size_t index = 0; index < kThreads; ++index) {
    threads.emplace_back([&, index] {
      start.arrive_and_wait();
      results[index] =
          DiskAnnIndexCache::instance().getOrLoad(graph.string(), 4);
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }

  ASSERT_NE(results.front(), nullptr);
  for (const auto& result : results) {
    EXPECT_EQ(result.get(), results.front().get());
  }
  EXPECT_EQ(pangrova::resource::ParsedArtifactCache::instance().size(), 1);
  EXPECT_EQ(pangrova::resource::ParsedArtifactCache::instance().reservedBytes(), 0);
}

TEST_F(DiskAnnIndexCacheTest, UnderstatedHeaderCannotEscapeReservation) {
  auto graph = buildGraph("understated.graph");
  {
    std::fstream output(graph, std::ios::binary | std::ios::in | std::ios::out);
    ASSERT_TRUE(output.good());
    output.seekp(7 * sizeof(uint64_t));
    const std::array<char, 8> one{1, 0, 0, 0, 0, 0, 0, 0};
    output.write(one.data(), static_cast<std::streamsize>(one.size()));
    ASSERT_TRUE(output.good());
  }
  pangrova::resource::ParsedArtifactCache::instance().configure(1024 * 1024);

  EXPECT_EQ(
      DiskAnnIndexCache::instance().getOrLoad(graph.string(), 4), nullptr);
  EXPECT_EQ(pangrova::resource::ParsedArtifactCache::instance().usedBytes(), 0);
  EXPECT_EQ(pangrova::resource::ParsedArtifactCache::instance().reservedBytes(), 0);
}

}  // namespace
}  // namespace pangrova::vector::diskann::test
