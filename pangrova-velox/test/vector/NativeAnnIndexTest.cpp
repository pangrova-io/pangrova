#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdlib>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "SelectedAnnRecallOracle.h"
#include "vector/hnsw/HnswIndex.h"
#include "vector/ivfpq/IvfPqIndex.h"
#include "vector/ann/BinaryIndexIo.h"

namespace pangrova::vector::test {
namespace {

class TestDirectory final {
 public:
  TestDirectory() {
    auto pattern = (std::filesystem::temp_directory_path() /
                    "pangrova-native-ann-XXXXXX").string();
    if (!::mkdtemp(pattern.data())) {
      throw std::runtime_error("Cannot create native ANN test directory");
    }
    path_ = pattern;
  }

  ~TestDirectory() {
    std::error_code ignored;
    std::filesystem::remove_all(path_, ignored);
  }

  const std::filesystem::path& path() const { return path_; }

 private:
  std::filesystem::path path_;
};

std::vector<float> lineVectors(int64_t count, int64_t dimension) {
  std::vector<float> values(static_cast<size_t>(count * dimension));
  for (int64_t row = 0; row < count; ++row) {
    values[static_cast<size_t>(row * dimension)] = static_cast<float>(row);
    values[static_cast<size_t>(row * dimension + 1)] =
        static_cast<float>(row % 5) / 10.0F;
  }
  return values;
}

TEST(NativeAnnIndexTest, PersistedMultiObjectRecallSeparatesCoverageDiscoveryAndExactRank) {
  TestDirectory directory;
  const auto selected = quality::componentFixture();
  const auto hnswPath = directory.path() / "hnsw";
  const auto ivfPath = directory.path() / "ivfpq";
  const auto diskPath = directory.path() / "diskann";
  std::filesystem::create_directories(hnswPath);
  std::filesystem::create_directories(ivfPath);
  std::filesystem::create_directories(diskPath);
  const auto hnsw = quality::measure<quality::HnswPolicy>(selected, hnswPath);
  const auto ivf = quality::measure<quality::IvfPqPolicy>(selected, ivfPath);
  const auto disk = quality::measure<quality::DiskAnnPolicy>(selected, diskPath);
  ASSERT_EQ(hnsw.size(), quality::queries(selected).size() * 3 * 3);
  ASSERT_EQ(ivf.size(), hnsw.size());
  ASSERT_EQ(disk.size(), hnsw.size());
  for (const auto* measurements : {&hnsw, &ivf, &disk}) {
    for (const auto& sample : *measurements) {
      EXPECT_GT(sample.physical_rows, sample.eligible_rows);
      EXPECT_EQ(sample.artifact_rows, sample.eligible_rows);
      EXPECT_LE(sample.discovered_rows, sample.artifact_rows);
      EXPECT_LE(sample.candidate_hits, sample.truth_rows);
      EXPECT_EQ(sample.final_hits, sample.candidate_hits);
    }
  }
  // This budget probes every list or requests every row in the reopened,
  // connected level-zero graph. Only this exhaustive case promises exact recall.
  for (const auto* exhaustive : {&hnsw, &ivf, &disk}) {
    for (const auto& sample : *exhaustive) {
      if (sample.budget == 2) {
        EXPECT_EQ(sample.discovered_rows, sample.artifact_rows);
        EXPECT_EQ(sample.final_hits, sample.truth_rows);
      }
    }
  }
}

TEST(NativeAnnIndexTest, HnswBuildsPersistsAndEnforcesResidentQuota) {
  TestDirectory directory;
  constexpr int64_t kCount = 64;
  constexpr int64_t kDimension = 4;
  auto vectors = lineVectors(kCount, kDimension);
  hnsw::HnswIndex index({kDimension, 8, 32});
  index.build(vectors.data(), kCount, kDimension);
  const auto path = directory.path() / "segment.hnsw";
  ASSERT_TRUE(index.save(path.string()));

  const auto resident = hnsw::HnswIndex::residentBytesFromDisk(
      path.string(), kDimension);
  ASSERT_TRUE(resident.has_value());
  hnsw::HnswIndex rejected({kDimension, 2, 2});
  EXPECT_FALSE(rejected.load(path.string(), *resident - 1));
  hnsw::HnswIndex loaded({kDimension, 2, 2});
  ASSERT_TRUE(loaded.load(path.string(), *resident));
  EXPECT_EQ(loaded.size(), kCount);
  EXPECT_EQ(loaded.dimension(), kDimension);

  const float query[] = {11.1F, 0.1F, 0.0F, 0.0F};
  auto result = loaded.search(query, 5, 32);
  ASSERT_EQ(result.size(), 5);
  EXPECT_EQ(result.front().node_id, 11);
}

TEST(NativeAnnIndexTest, Float32WideDistancesPreserveFiniteRankAfterReopen) {
  for (const int64_t dimension : {8, 16, 17}) {
    for (const float magnitude : {1.0e30F, 1.0e-30F}) {
      SCOPED_TRACE(dimension);
      SCOPED_TRACE(magnitude);
      const double wide = magnitude;
      const double expected_l2 = 2.0 * wide * std::sqrt(static_cast<double>(dimension));
      const double expected_dot = static_cast<double>(dimension) * wide * wide;
      const std::vector<float> positive(dimension, magnitude);
      const std::vector<float> negative(dimension, -magnitude);
      EXPECT_NEAR(l2Distance(positive.data(), negative.data(), dimension),
                  expected_l2, expected_l2 * 1e-12);
      EXPECT_NEAR(cosineDistance(positive.data(), negative.data(), dimension), 2.0, 1e-12);
      EXPECT_NEAR(cosineDistance(positive.data(), positive.data(), dimension), 0.0, 1e-12);
      EXPECT_NEAR(innerProduct(positive.data(), negative.data(), dimension),
                  expected_dot, expected_dot * 1e-12);
      // The actual persisted graph must rank real rows rather than tying all
      // finite candidates after the SIMD fast path over-/underflows.
      TestDirectory directory;
      std::vector<float> rows;
      for (const float scale : {3.0F, 1.0F, 4.0F, 2.0F}) {
        rows.insert(rows.end(), dimension, scale * magnitude);
      }
      hnsw::HnswIndex graph({dimension, 3, 8, DistanceMetric::L2});
      graph.build(rows.data(), 4, dimension);
      const auto path = directory.path() / "wide.hnsw";
      ASSERT_TRUE(graph.save(path.string()));
      const auto resident = hnsw::HnswIndex::residentBytesFromDisk(path.string(), dimension);
      ASSERT_TRUE(resident.has_value());
      hnsw::HnswIndex loaded({dimension, 2, 2});
      ASSERT_TRUE(loaded.load(path.string(), *resident));
      const std::vector<float> query(dimension, 0.0F);
      auto ranked = loaded.search(query.data(), 4, 8);
      ASSERT_EQ(ranked.size(), 4);
      const std::array<int64_t, 4> expected{1, 3, 0, 2};
      for (size_t i = 0; i < ranked.size(); ++i) {
        EXPECT_EQ(ranked[i].node_id, expected[i]);
        const double value = rows[expected[i] * dimension];
        const double exact = value * std::sqrt(static_cast<double>(dimension));
        EXPECT_NEAR(ranked[i].distance, exact, exact * 1e-12);
      }
    }
  }
}

TEST(NativeAnnIndexTest, HnswRejectsTruncatedArtifactBeforeAllocation) {
  TestDirectory directory;
  const auto path = directory.path() / "truncated.hnsw";
  std::ofstream output(path, std::ios::binary);
  output.write("HNSW", 4);
  output.close();

  EXPECT_FALSE(hnsw::HnswIndex::residentBytesFromDisk(path.string(), 4));
  hnsw::HnswIndex loaded({4, 2, 2});
  EXPECT_FALSE(loaded.load(path.string(), 1024));
}

// ef_construction bounds searchLayer's two priority queues and visited set, so a
// larger value needs more scratch. The estimate used to omit it entirely, which
// let a build pass admission and then fail mid-way against the real pool.
TEST(NativeAnnIndexTest, HnswEstimateGrowsWithEfConstruction) {
  constexpr int64_t kCount = 10'000;
  constexpr int64_t kDimension = 8;
  constexpr int64_t kConnections = 16;
  const uint64_t small = hnsw::HnswIndex::estimatePeakBuildBytes(
      kCount, kDimension, kConnections, kConnections);
  const uint64_t large = hnsw::HnswIndex::estimatePeakBuildBytes(
      kCount, kDimension, kConnections, 4096);
  EXPECT_GT(large, small);
  EXPECT_LT(small, large);
}

TEST(NativeAnnIndexTest, HnswEstimateRejectsEfBelowConnections) {
  EXPECT_THROW(
      hnsw::HnswIndex::estimatePeakBuildBytes(100, 8, 16, 8),
      std::invalid_argument);
}

TEST(NativeAnnIndexTest, HnswBuildRejectsInsufficientMemoryGrant) {
  constexpr int64_t kCount = 64;
  constexpr int64_t kDimension = 4;
  constexpr int64_t kConnections = 8;
  auto vectors = lineVectors(kCount, kDimension);
  const uint64_t estimated = hnsw::HnswIndex::estimatePeakBuildBytes(
      kCount, kDimension, kConnections, 32);

  hnsw::HnswIndex rejected({kDimension, kConnections, 32});
  try {
    rejected.build(vectors.data(), kCount, kDimension, estimated - 1);
    FAIL() << "HNSW must reject an undersized grant before graph allocation";
  } catch (const std::runtime_error& error) {
    EXPECT_NE(std::string(error.what()).find("RESOURCE_EXHAUSTED"),
              std::string::npos);
  }

  hnsw::HnswIndex admitted({kDimension, kConnections, 32});
  EXPECT_NO_THROW(admitted.build(
      vectors.data(), kCount, kDimension, estimated));
  EXPECT_EQ(admitted.size(), kCount);

  hnsw::HnswIndex runtime_checked({kDimension, kConnections, 32});
  EXPECT_THROW(runtime_checked.build(
      vectors.data(), kCount, kDimension, estimated, estimated),
      std::runtime_error);
}

TEST(NativeAnnIndexTest, IvfPqBuildsPersistsAndSearchesEveryProbeList) {
  TestDirectory directory;
  constexpr int64_t kCount = 128;
  constexpr int64_t kDimension = 4;
  constexpr int64_t kClusters = 8;
  auto vectors = lineVectors(kCount, kDimension);
  ivfpq::IvfPqIndex index({kDimension, kClusters, 2, 4, 12, 128});
  index.build(vectors.data(), kCount, kDimension);
  const auto path = directory.path() / "segment.ivfpq";
  ASSERT_TRUE(index.save(path.string()));

  const auto resident = ivfpq::IvfPqIndex::residentBytesFromDisk(
      path.string(), kDimension);
  ASSERT_TRUE(resident.has_value());
  ivfpq::IvfPqIndex rejected({kDimension, 1, 1, 1, 1, 1});
  EXPECT_FALSE(rejected.load(path.string(), *resident - 1));
  ivfpq::IvfPqIndex loaded({kDimension, 1, 1, 1, 1, 1});
  ASSERT_TRUE(loaded.load(path.string(), *resident));
  EXPECT_EQ(loaded.size(), kCount);
  EXPECT_EQ(loaded.coarseClusters(), kClusters);

  const float query[] = {37.05F, 0.2F, 0.0F, 0.0F};
  auto result = loaded.search(query, 16, kClusters);
  ASSERT_EQ(result.size(), 16);
  EXPECT_NE(
      std::find_if(result.begin(), result.end(), [](const auto& candidate) {
        return candidate.node_id == 37;
      }),
      result.end());
}

TEST(NativeAnnIndexTest, IvfPqPreservesRequestedClusterContractForSmallPages) {
  TestDirectory directory;
  constexpr int64_t kDimension = 4;
  auto vectors = lineVectors(4, kDimension);
  ivfpq::IvfPqIndex index({kDimension, 16, 2, 2, 4, 4});
  index.build(vectors.data(), 4, kDimension);
  const auto path = directory.path() / "small.ivfpq";
  ASSERT_TRUE(index.save(path.string()));

  ivfpq::IvfPqIndex loaded({kDimension, 1, 1, 1, 1, 1});
  const auto resident = ivfpq::IvfPqIndex::residentBytesFromDisk(
      path.string(), kDimension);
  ASSERT_TRUE(resident.has_value());
  ASSERT_TRUE(loaded.load(path.string(), *resident));
  EXPECT_EQ(loaded.coarseClusters(), 16);
  const float query[] = {0, 0, 0, 0};
  EXPECT_FALSE(loaded.search(query, 1, 8).empty());
}

class CountingWireBuffer final : public std::stringbuf {
 public:
  size_t largestRead() const { return largest_read_; }
  size_t largestWrite() const { return largest_write_; }
  size_t reads() const { return reads_; }
  size_t writes() const { return writes_; }

 protected:
  std::streamsize xsgetn(char* destination, std::streamsize count) override {
    largest_read_ = std::max(largest_read_, static_cast<size_t>(count));
    ++reads_;
    return std::stringbuf::xsgetn(destination, count);
  }

  std::streamsize xsputn(const char* source, std::streamsize count) override {
    largest_write_ = std::max(largest_write_, static_cast<size_t>(count));
    ++writes_;
    return std::stringbuf::xsputn(source, count);
  }

 private:
  size_t largest_read_{0};
  size_t largest_write_{0};
  size_t reads_{0};
  size_t writes_{0};
};

TEST(NativeAnnIndexTest, BulkWireIsCanonicalLittleEndianAcrossChunkBoundaries) {
  constexpr size_t kChunkBytes = 64 * 1024;
  const std::vector<uint32_t> float_bits = {
      0, 0x80000000U, 1, 0x007fffffU, 0x3f800000U, 0x7f7fffffU, 0xbf800000U};
  std::vector<float> floats(2 * kChunkBytes / sizeof(float) + 3);
  std::string golden;
  for (size_t index = 0; index < floats.size(); ++index) {
    const uint32_t bits = float_bits[index % float_bits.size()];
    floats[index] = std::bit_cast<float>(bits);
    for (int shift = 0; shift < 32; shift += 8) {
      golden.push_back(static_cast<char>((bits >> shift) & 0xffU));
    }
  }
  const std::vector<int64_t> ids = {0, 1, -1, std::numeric_limits<int64_t>::max(),
                                    std::numeric_limits<int64_t>::min()};
  for (const int64_t id : ids) {
    const auto bits = static_cast<uint64_t>(id);
    for (int shift = 0; shift < 64; shift += 8) {
      golden.push_back(static_cast<char>((bits >> shift) & 0xffU));
    }
  }

  CountingWireBuffer buffer;
  std::iostream stream(&buffer);
  ASSERT_TRUE(ann::writeLittleEndianArray<float>(stream, floats));
  ASSERT_TRUE(ann::writeLittleEndianArray<int64_t>(stream, ids));
  EXPECT_EQ(buffer.str(), golden);
  EXPECT_LE(buffer.largestWrite(), kChunkBytes);
  EXPECT_EQ(buffer.writes(), 4);

  stream.seekg(0);
  std::vector<float> decoded(floats.size());
  std::vector<int64_t> decoded_ids(ids.size());
  ASSERT_TRUE(ann::readLittleEndianArray<float>(stream, decoded));
  ASSERT_TRUE(ann::readLittleEndianArray<int64_t>(stream, decoded_ids));
  EXPECT_EQ(buffer.largestRead(), kChunkBytes);
  EXPECT_EQ(buffer.reads(), 4);
  for (size_t index = 0; index < decoded.size(); ++index) {
    EXPECT_EQ(std::bit_cast<uint32_t>(decoded[index]), std::bit_cast<uint32_t>(floats[index]));
  }
  EXPECT_EQ(decoded_ids, ids);

  std::istringstream truncated(golden.substr(0, floats.size() * sizeof(float) - 1));
  EXPECT_FALSE(ann::readLittleEndianArray<float>(truncated, decoded));
}

TEST(NativeAnnIndexTest, BulkArtifactRoundTripKeepsSerializedBytesAndCandidateScores) {
  TestDirectory directory;
  constexpr int64_t kCount = 1025;
  constexpr int64_t kDimension = 16;
  auto vectors = lineVectors(kCount, kDimension);
  const auto readBytes = [](const std::filesystem::path& path) {
    std::ifstream input(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(input),
                       std::istreambuf_iterator<char>());
  };
  const auto compare = [](const auto& before, const auto& after) {
    ASSERT_EQ(before.size(), after.size());
    for (size_t index = 0; index < before.size(); ++index) {
      EXPECT_EQ(before[index].node_id, after[index].node_id);
      EXPECT_EQ(std::bit_cast<uint64_t>(before[index].distance),
                std::bit_cast<uint64_t>(after[index].distance));
    }
  };
  for (const auto metric : {DistanceMetric::L2, DistanceMetric::COSINE,
                            DistanceMetric::INNER_PRODUCT}) {
    hnsw::HnswIndex graph({kDimension, 4, 8, metric});
    graph.build(vectors.data(), kCount, kDimension);
    const auto graph_path = directory.path() / "bulk.hnsw";
    const auto graph_copy = directory.path() / "bulk-copy.hnsw";
    ASSERT_TRUE(graph.save(graph_path.string()));
    hnsw::HnswIndex loaded_graph({kDimension, 2, 2});
    const auto graph_resident = hnsw::HnswIndex::residentBytesFromDisk(graph_path.string(), kDimension);
    ASSERT_TRUE(graph_resident.has_value());
    ASSERT_TRUE(loaded_graph.load(graph_path.string(), *graph_resident));
    ASSERT_TRUE(loaded_graph.save(graph_copy.string()));
    EXPECT_EQ(readBytes(graph_path), readBytes(graph_copy));
    compare(graph.search(vectors.data(), 8, 32), loaded_graph.search(vectors.data(), 8, 32));

    ivfpq::IvfPqIndex pq({kDimension, 8, 4, 4, 3, 128, metric});
    pq.build(vectors.data(), kCount, kDimension);
    const auto pq_path = directory.path() / "bulk.ivfpq";
    const auto pq_copy = directory.path() / "bulk-copy.ivfpq";
    ASSERT_TRUE(pq.save(pq_path.string()));
    ivfpq::IvfPqIndex loaded_pq({kDimension, 1, 1, 1, 1, 1});
    const auto pq_resident = ivfpq::IvfPqIndex::residentBytesFromDisk(pq_path.string(), kDimension);
    ASSERT_TRUE(pq_resident.has_value());
    ASSERT_TRUE(loaded_pq.load(pq_path.string(), *pq_resident));
    ASSERT_TRUE(loaded_pq.save(pq_copy.string()));
    EXPECT_EQ(readBytes(pq_path), readBytes(pq_copy));
    compare(pq.search(vectors.data(), 8, 8), loaded_pq.search(vectors.data(), 8, 8));
  }
}

TEST(NativeAnnIndexTest, BulkLoadsStillRejectInvalidFiniteValuesAndRowIdentities) {
  TestDirectory directory;
  auto vectors = lineVectors(64, 4);
  hnsw::HnswIndex graph({4, 4, 8});
  graph.build(vectors.data(), 64, 4);
  const auto graph_path = directory.path() / "invalid-finite.hnsw";
  ASSERT_TRUE(graph.save(graph_path.string()));
  {
    std::fstream output(graph_path, std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(output.good());
    output.seekp(6 * sizeof(uint64_t) + sizeof(uint32_t));
    ann::writeFloat(output, std::numeric_limits<float>::infinity());
    ASSERT_TRUE(output.good());
  }
  EXPECT_FALSE(graph.load(graph_path.string(), 1024 * 1024));
  EXPECT_EQ(graph.size(), 64); // A rejected load never replaces a usable index.

  ivfpq::IvfPqIndex pq({4, 4, 2, 2, 3, 64});
  pq.build(vectors.data(), 64, 4);
  const auto pq_path = directory.path() / "invalid-id.ivfpq";
  ASSERT_TRUE(pq.save(pq_path.string()));
  {
    std::fstream artifact(pq_path, std::ios::in | std::ios::out | std::ios::binary);
    std::array<uint64_t, 8> header{};
    for (auto& value : header) {
      ASSERT_TRUE(ann::readUint64(artifact, value));
    }
    // Skip the actual serialized centroid cells and list offsets.
    const auto id_offset = sizeof(header) +
        (header[3] + header[6]) * header[2] * sizeof(float) +
        (header[3] + 1) * sizeof(uint64_t);
    artifact.seekp(static_cast<std::streamoff>(id_offset));
    ann::writeUint64(artifact, std::numeric_limits<uint64_t>::max());
    ASSERT_TRUE(artifact.good());
  }
  EXPECT_FALSE(pq.load(pq_path.string(), 1024 * 1024));
  EXPECT_EQ(pq.size(), 64);
}

TEST(NativeAnnIndexTest, AllMetricsSurvivePersistenceAndProduceDistinctRankings) {
  // The closest vector is different for each metric; L2-only implementations
  // cannot accidentally satisfy this regression.
  const std::vector<float> vectors{1, 0.25F, 2, 0, 100, 1, -1, 0};
  const float query[]{1, 0};
  for (const auto metric : {DistanceMetric::L2, DistanceMetric::COSINE,
                            DistanceMetric::INNER_PRODUCT}) {
    TestDirectory directory;
    const int64_t expected = metric == DistanceMetric::L2 ? 0
        : metric == DistanceMetric::COSINE ? 1 : 2;
    const double expected_distance = metricDistance(
        metric, query, vectors.data() + expected * 2, 2);
    hnsw::HnswIndex graph({2, 3, 8, metric});
    graph.build(vectors.data(), 4, 2);
    const auto graph_path = directory.path() / "metric.hnsw";
    ASSERT_TRUE(graph.save(graph_path.string()));
    hnsw::HnswIndex loaded_graph({2, 2, 2});
    ASSERT_TRUE(loaded_graph.load(graph_path.string(), 1024 * 1024));
    EXPECT_EQ(loaded_graph.metric(), metric);
    auto graph_candidates = loaded_graph.search(query, 4, 8);
    ASSERT_EQ(graph_candidates.size(), 4);
    EXPECT_EQ(graph_candidates.front().node_id, expected);
    EXPECT_NEAR(graph_candidates.front().distance, expected_distance, 1e-6);

    ivfpq::IvfPqIndex pq({2, 4, 2, 2, 4, 4, metric});
    pq.build(vectors.data(), 4, 2);
    const auto pq_path = directory.path() / "metric.ivfpq";
    ASSERT_TRUE(pq.save(pq_path.string()));
    ivfpq::IvfPqIndex loaded_pq({2, 1, 1, 1, 1, 1});
    ASSERT_TRUE(loaded_pq.load(pq_path.string(), 1024 * 1024));
    EXPECT_EQ(loaded_pq.metric(), metric);
    auto pq_candidates = loaded_pq.search(query, 4, 4);
    ASSERT_EQ(pq_candidates.size(), 4);
    EXPECT_EQ(pq_candidates.front().node_id, expected);
    EXPECT_NEAR(pq_candidates.front().distance, expected_distance, 1e-6);
  }
}

TEST(NativeAnnIndexTest, RejectsLegacyFormatAndUnknownPersistedMetric) {
  const std::vector<float> vectors{1, 0, 0, 1};
  for (bool hnsw : {true, false}) {
    for (bool legacy : {true, false}) {
      TestDirectory directory;
      const auto path = directory.path() / "invalid.index";
      if (hnsw) {
        hnsw::HnswIndex index({2, 2, 2});
        index.build(vectors.data(), 2, 2);
        ASSERT_TRUE(index.save(path.string()));
      } else {
        ivfpq::IvfPqIndex index({2, 2, 1, 1, 2, 2});
        index.build(vectors.data(), 2, 2);
        ASSERT_TRUE(index.save(path.string()));
      }
      std::fstream bytes(path, std::ios::binary | std::ios::in | std::ios::out);
      bytes.seekp(legacy ? 0 : (hnsw ? 32 : 56));
      ann::writeUint64(bytes, legacy
          ? (hnsw ? 0x484E535700000001ULL : 0x4956465051000001ULL)
          : 3);
      bytes.close();
      if (hnsw) {
        EXPECT_FALSE(hnsw::HnswIndex::residentBytesFromDisk(path.string(), 2));
        hnsw::HnswIndex loaded({2, 2, 2});
        EXPECT_FALSE(loaded.load(path.string(), 1024 * 1024));
      } else {
        EXPECT_FALSE(ivfpq::IvfPqIndex::residentBytesFromDisk(path.string(), 2));
        ivfpq::IvfPqIndex loaded({2, 1, 1, 1, 1, 1});
        EXPECT_FALSE(loaded.load(path.string(), 1024 * 1024));
      }
    }
  }
}

TEST(NativeAnnIndexTest, InnerProductCandidatesRetainDoubleRange) {
  TestDirectory directory;
  const std::vector<float> vectors{1e30F, 0, 2e30F, 0, 3e30F, 0, -1e30F, 0};
  const float query[]{1e30F, 0};
  hnsw::HnswIndex graph({2, 3, 8, DistanceMetric::INNER_PRODUCT});
  graph.build(vectors.data(), 4, 2);
  auto graph_candidates = graph.search(query, 4, 8);
  ASSERT_EQ(graph_candidates.size(), 4);
  EXPECT_EQ(graph_candidates.front().node_id, 2);
  EXPECT_TRUE(std::isfinite(graph_candidates.front().distance));
  EXPECT_LT(graph_candidates.front().distance, -1e60);
  ivfpq::IvfPqIndex pq({2, 4, 2, 2, 4, 4, DistanceMetric::INNER_PRODUCT});
  pq.build(vectors.data(), 4, 2);
  auto pq_candidates = pq.search(query, 4, 4);
  ASSERT_EQ(pq_candidates.size(), 4);
  EXPECT_EQ(pq_candidates.front().node_id, 2);
  EXPECT_TRUE(std::isfinite(pq_candidates.front().distance));
  EXPECT_LT(pq_candidates.front().distance, -1e60);
}

}  // namespace
}  // namespace pangrova::vector::test
