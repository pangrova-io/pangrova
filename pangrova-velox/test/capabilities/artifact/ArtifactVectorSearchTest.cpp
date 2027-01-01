#include <gtest/gtest.h>

#include <openssl/evp.h>
#include <boost/multiprecision/cpp_bin_float.hpp>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <set>
#include <folly/CancellationToken.h>

#include "TestMemoryHelper.h"
#include "capabilities/artifact/ArtifactVectorSearch.h"
#include "capabilities/artifact/RowLocatorSidecar.h"
#include "capabilities/artifact/RowLocatorIndex.h"
#include "capabilities/artifact/VectorCandidateRescorer.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/resource/artifact/cache/ImmutableArtifactCache.h"
#include "engine/resource/artifact/cache/ParsedArtifactCache.h"
#include "vector/ann/RawVectorSidecar.h"
#include "vector/diskann/DiskAnnBuilder.h"
#include "vector/diskann/DiskAnnIndexCache.h"
#include "engine/velox/plan/OperatorMemoryResource.h"

namespace pangrova::artifact::test {
namespace {
namespace proto = pangrova::protocol::v2;

std::string digest(const std::filesystem::path& path) {
  std::ifstream input(path, std::ios::binary);
  std::string bytes((std::istreambuf_iterator<char>(input)), {});
  std::array<unsigned char, EVP_MAX_MD_SIZE> output{};
  unsigned int length = 0;
  if (EVP_Digest(bytes.data(), bytes.size(), output.data(), &length, EVP_sha256(), nullptr) != 1
      || length != 32) throw std::runtime_error("SHA-256 failed for real artifact bytes");
  return {reinterpret_cast<const char*>(output.data()), length};
}

class ArtifactVectorSearchTest : public ::testing::Test {
 protected:
  void SetUp() override {
    auto directory = (std::filesystem::temp_directory_path() /
                      "pangrova-filtered-artifact-XXXXXX").string();
    ASSERT_NE(::mkdtemp(directory.data()), nullptr);
    directory_ = directory;
    if (pangrova::resource::ParsedArtifactCache::instance().enabled()) {
      pangrova::resource::ParsedArtifactCache::instance().shutdown();
    }
    resource::ImmutableArtifactCache::instance().shutdown();
    resource::ImmutableArtifactCache::instance().configure((directory_ / "cache").string(), 4 * 1024 * 1024);
    pangrova::resource::ParsedArtifactCache::instance().configure(4 * 1024 * 1024);
    root_ = pangrova::test::testRootPool("FilteredArtifactSearchRoot");
    pool_ = root_->addLeafChild("FilteredArtifactSearch");
    resource_ = std::make_unique<velox::OperatorMemoryResource>(pool_.get());
    build();
  }
  void TearDown() override {
    resource_.reset();
    pool_.reset();
    root_.reset();
    pangrova::resource::ParsedArtifactCache::instance().shutdown();
    resource::ImmutableArtifactCache::instance().shutdown();
    if (!directory_.empty()) {
      std::filesystem::remove_all(directory_);
    }
  }
  void build() {
    const std::array<float, 16> values{0, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0};
    vector::diskann::VamanaConfig config;
    config.dimension = 4;
    config.maxDegree = 3;
    config.searchListSize = 4;
    config.pqSubvectors = 2;
    config.pqBitsPerCode = 2;
    config.beamWidth = 2;
    graph_ = directory_ / "source.graph";
    vector::diskann::DiskAnnBuilder(config).buildFromVectors(values.data(), 4, 4, graph_.string());
    auto locators = directory_ / "source.locators";
    RowLocatorSidecar::writePhysicalRowPositions(locators.string(), positions_);
    add(graph_, "DISKANN_GRAPH", 0);
    add(graph_.string() + ".vecs", "RAW_VECTORS", 1);
    add(locators, "ROW_LOCATORS", 2);
  }
  void add(const std::filesystem::path& path, std::string role, uint32_t ordinal, uint64_t rows = 4) {
    proto::ArtifactObject object;
    object.set_object_id("source-object:" + role);
    object.set_source_object_id("source-object");
    object.set_opaque_uri(path.string());
    object.set_scope(proto::ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT);
    object.set_object_role(std::move(role));
    object.set_ordinal(ordinal);
    object.set_row_count(rows);
    object.set_size_bytes(std::filesystem::file_size(path));
    object.mutable_checksum()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
    object.mutable_checksum()->set_digest(digest(path));
    bytes_ += object.size_bytes();
    objects_.push_back(std::move(object));
  }
  std::unique_ptr<ArtifactVectorSearch> source() {
    return std::make_unique<ArtifactVectorSearch>(objects_, 4, bytes_, *resource_, [] {});
  }
  std::vector<uint64_t> exact(const std::set<uint64_t>& eligible, size_t k) {
    using Number = boost::multiprecision::cpp_bin_float_100;
    std::vector<std::pair<Number, uint64_t>> scored;
    for (size_t node = 0; node < positions_.size(); ++node) {
      if (!eligible.contains(positions_[node])) continue;
      Number delta = Number(node) - Number(1) / 4;
      scored.emplace_back(delta * delta, positions_[node]);
    }
    std::sort(scored.begin(), scored.end());
    std::vector<uint64_t> result;
    for (size_t row = 0; row < std::min(k, scored.size()); ++row) result.push_back(scored[row].second);
    return result;
  }
  const std::array<float, 4> query_{0.25f, 0, 0, 0};
  const std::array<uint64_t, 4> positions_{3, 9, 23, 17};
  std::filesystem::path directory_;
  std::filesystem::path graph_;
  std::vector<proto::ArtifactObject> objects_;
  uint64_t bytes_ = 0;
  std::shared_ptr<facebook::velox::memory::MemoryPool> root_;
  std::shared_ptr<facebook::velox::memory::MemoryPool> pool_;
  std::unique_ptr<velox::OperatorMemoryResource> resource_;
};

TEST_F(ArtifactVectorSearchTest, TraversesNonmatchingBridgesThenReturnsExactEligibleOrder) {
  auto search = source();
  search->addEligible(23);
  search->addEligible(17);
  VectorSearchUsage usage;
  {
    auto result = search->search(query_, {2, 4, 4}, usage, [] {});
    EXPECT_EQ(std::vector<uint64_t>(result.begin(), result.end()), exact({23, 17}, 2));
  }
  EXPECT_EQ(usage.expanded, 4);
  EXPECT_EQ(usage.rescored, 2);
  EXPECT_EQ(search->eligibleCount(), 2);
  EXPECT_GT(pool_->usedBytes(), 0);
  search.reset();
  EXPECT_EQ(pool_->usedBytes(), 0);
}

TEST_F(ArtifactVectorSearchTest, DenseUnorderedLocatorsPreserveExactFilteredNodeIdentity) {
  auto direct = objects_;
  const auto locators = directory_ / "dense-unordered.locators";
  RowLocatorSidecar::writePhysicalRowPositions(
      locators.string(), std::array<uint64_t, 4>{103, 105, 104, 106});
  direct[2].set_opaque_uri(locators.string());
  direct[2].mutable_checksum()->set_digest(digest(locators));
  auto search = std::make_unique<ArtifactVectorSearch>(direct, 4, bytes_, *resource_, [] {});
  search->addEligible(104);
  search->addEligible(105);
  EXPECT_THROW(search->addEligible(105), std::runtime_error);
  EXPECT_THROW(search->addEligible(107), std::runtime_error);
  VectorSearchUsage usage;
  {
    auto result = search->search(query_, {2, 4, 4}, usage, [] {});
    // The source vectors are unchanged: graph ordinals 1 and 2 remain
    // the exact eligible rows, regardless of physical locator order.
    EXPECT_EQ(std::vector<uint64_t>(result.begin(), result.end()),
              (std::vector<uint64_t>{105, 104}));
  }
  EXPECT_EQ(usage.rescored, 2);
  search.reset();
  EXPECT_EQ(pool_->usedBytes(), 0);
}

TEST_F(ArtifactVectorSearchTest, FilteredExactRankingAcrossSeveralRescoreRuns) {
  constexpr size_t rows = 777;
  std::vector<float> values;
  std::vector<uint64_t> positions;
  std::vector<std::pair<double, uint64_t>> expected;
  for (size_t i = 0; i < rows; ++i) {
    const auto physical = 1000 + ((i * 13) % rows);
    positions.push_back(physical);
    const auto x = static_cast<float>(i % 29);
    const auto y = static_cast<float>((i / 29) % 13);
    const auto z = static_cast<float>(i % 7);
    values.insert(values.end(), {x, y, z, 0.0f});
    if (i % 7 != 0) {
      const double dx = x - 0.25;
      expected.emplace_back(dx * dx + double(y) * y + double(z) * z, physical);
    }
  }
  std::sort(expected.begin(), expected.end());
  vector::diskann::VamanaConfig config;
  config.dimension = 4;
  config.maxDegree = 8;
  config.searchListSize = 24;
  config.pqSubvectors = 2;
  config.pqBitsPerCode = 2;
  config.beamWidth = 2;
  const auto graph = directory_ / "wide.graph";
  vector::diskann::DiskAnnBuilder(config).buildFromVectors(values.data(), rows, 4, graph.string());
  const auto locators = directory_ / "wide.locators";
  RowLocatorSidecar::writePhysicalRowPositions(locators.string(), positions);
  objects_.clear();
  bytes_ = 0;
  add(graph, "DISKANN_GRAPH", 0, rows);
  add(graph.string() + ".vecs", "RAW_VECTORS", 1, rows);
  add(locators, "ROW_LOCATORS", 2, rows);
  auto search = source();
  for (size_t i = 0; i < rows; ++i) {
    if (i % 7 != 0) search->addEligible(positions[i]);
  }
  const auto retained = pool_->usedBytes();
  for (const auto limit : {size_t{17}, expected.size()}) {
    VectorSearchUsage usage;
    {
      auto result = search->search(query_, {limit, rows, rows}, usage, [] {});
      ASSERT_EQ(result.size(), limit);
      for (size_t i = 0; i < limit; ++i) EXPECT_EQ(result[i], expected[i].second);
    }
    EXPECT_EQ(usage.expanded, rows);
    EXPECT_EQ(usage.rescored, expected.size());
    EXPECT_EQ(usage.candidate_shortfall, 0);
    EXPECT_EQ(pool_->usedBytes(), retained);
  }
}

TEST_F(ArtifactVectorSearchTest, SharedExactCursorReadsSelectedRunsAcrossRepositions) {
  for (const auto& [row_count, dimension] :
      {std::pair<size_t, size_t>{600, 32}, {4, 32768}}) {
    const auto path = directory_ / ("selected-" + std::to_string(dimension) + ".vecs");
    std::vector<float> values(row_count * dimension);
    for (size_t i = 0; i < values.size(); ++i) {
      values[i] = static_cast<float>(static_cast<int64_t>(i % 65521) - 32760) * 0.125f;
    }
    vector::ann::writeRawVectorSidecar(path.string(), values);
    const auto retained = pool_->usedBytes();
    {
      ExactVectorReadCursor cursor(path.string(), values.size() * sizeof(float), dimension);
      resource::OwnerVector<float> selected(resource_.get());
      // One raw sidecar reopened, first sparse, then a sequential pair,
      // a multi-chunk run, an immediate adjacent read and backward seeks.
      const std::array<std::pair<size_t, size_t>, 7> windows{{
          {row_count - 1, 1}, {0, 1}, {1, 1}, {0, row_count - 1},
          {row_count - 1, 1}, {row_count / 2, 1}, {0, 1}}};
      for (const auto& [first, count] : windows) {
        selected.resize(count * dimension);
        cursor.read(first, selected);
        EXPECT_TRUE(std::equal(selected.begin(), selected.end(),
            values.begin() + first * dimension));
      }
    }
    EXPECT_EQ(pool_->usedBytes(), retained);
  }
}

TEST_F(ArtifactVectorSearchTest, SharedExactBatchReportsShortReadBeforeReturningARow) {
  auto shortened = directory_ / "shortened.vecs";
  std::filesystem::copy_file(graph_.string() + ".vecs", shortened);
  const auto bytes = std::filesystem::file_size(shortened);
  RowLocatorIndex locators(*resource_);
  locators.load((directory_ / "source.locators").string(), 4,
      RowLocatorIndex::Lookup::FORWARD_ONLY, [] {});
  const auto retained = pool_->usedBytes();
  size_t returned = 0;
  {
    ExactVectorReadCursor reader(shortened.string(), bytes, query_.size());
    std::filesystem::resize_file(shortened, bytes - 1);
    resource::OwnerVector<float> scratch(resource_.get());
    std::array<int64_t, 1> rows{3};
    EXPECT_THROW(reader.visitCandidates(rows, locators, query_, vector::DistanceMetric::L2, scratch,
        [&](auto) { ++returned; }, [] {}), std::runtime_error);
  }
  EXPECT_EQ(returned, 0);
  EXPECT_EQ(pool_->usedBytes(), retained);
}

TEST_F(ArtifactVectorSearchTest, EmptyEligibilityIsSuccessfulAndUnderfilledExplorationReportsShortfall) {
  auto search = source();
  VectorSearchUsage empty;
  EXPECT_TRUE(search->search(query_, {3, 4, 4}, empty, [] {}).empty());
  EXPECT_EQ(empty.expanded, 0);
  EXPECT_EQ(empty.rescored, 0);
  auto graph = vector::diskann::DiskAnnIndexCache::instance().getOrLoad(graph_.string(), 4);
  ASSERT_NE(graph, nullptr);
  const auto nonmedoid = (graph->medoid() + 1) % 4;
  search->addEligible(positions_[nonmedoid]);
  VectorSearchUsage bounded;
  auto underfilled = search->search(query_, {1, 1, 4}, bounded, [] {});
  EXPECT_TRUE(underfilled.empty());
  EXPECT_EQ(bounded.rescored, 0);
  EXPECT_EQ(bounded.candidate_shortfall, 1u);
}

TEST_F(ArtifactVectorSearchTest, FullCandidateCardinalityIsNotProofOfRecallAtK) {
  auto search = source();
  for (auto position : positions_) search->addEligible(position);
  VectorSearchUsage usage;
  auto limited = search->search(query_, {1, 1, 1}, usage, [] {});
  ASSERT_EQ(limited.size(), 1);
  EXPECT_EQ(usage.candidate_shortfall, 0);
  EXPECT_NE(std::vector<uint64_t>(limited.begin(), limited.end()), exact({3, 9, 23, 17}, 1));
  VectorSearchUsage full;
  auto complete = search->search(query_, {1, 4, 4}, full, [] {});
  EXPECT_EQ(std::vector<uint64_t>(complete.begin(), complete.end()), exact({3, 9, 23, 17}, 1));
}

TEST_F(ArtifactVectorSearchTest, UnfilteredTraversalHonorsItsOwnerAndCancellation) {
  auto search = source();
  const auto retained = pool_->usedBytes();
  size_t checkpoints = 0;
  EXPECT_THROW(search->searchUnfiltered(query_, 4, 2, 4, [&] {
    if (++checkpoints == 4) throw std::runtime_error("cancel actual graph walk");
  }), std::runtime_error);
  EXPECT_EQ(pool_->usedBytes(), retained);
  auto full = search->searchUnfiltered(query_, 4, 2, 4, [] {});
  EXPECT_EQ(std::vector<uint64_t>(full.begin(), full.end()), exact({3, 9, 23, 17}, 2));
}

TEST_F(ArtifactVectorSearchTest, UnfilteredExactRankUsesCanonicalPhysicalTies) {
  auto search = source();
  const auto retained = pool_->usedBytes();
  const std::array<float, 4> midpoint{1.5f, 0, 0, 0};
  for (int replay = 0; replay < 2; ++replay) {
    {
      auto result = search->searchUnfiltered(midpoint, 4, 4, 4, [] {});
      // Actual node distances tie at the midpoint. The physical identities
      // 9,23 must precede 3,17, independently of graph discovery order.
      EXPECT_EQ(std::vector<uint64_t>(result.begin(), result.end()),
                (std::vector<uint64_t>{9, 23, 3, 17}));
    }
    EXPECT_EQ(pool_->usedBytes(), retained);
  }
}

TEST_F(ArtifactVectorSearchTest, FilteredAndUnfilteredShareExactPhysicalTieOrdering) {
  auto search = source();
  const auto retained = pool_->usedBytes();
  for (const uint64_t position : {3, 9, 23, 17}) search->addEligible(position);
  const std::array<float, 4> midpoint{1.5f, 0, 0, 0};
  for (int replay = 0; replay < 2; ++replay) {
    VectorSearchUsage usage;
    {
      auto filtered = search->search(midpoint, {4, 4, 4}, usage, [] {});
      auto unfiltered = search->searchUnfiltered(midpoint, 4, 4, 4, [] {});
      EXPECT_EQ(std::vector<uint64_t>(filtered.begin(), filtered.end()),
                (std::vector<uint64_t>{9, 23, 3, 17}));
      EXPECT_EQ(filtered, unfiltered);
    }
    EXPECT_EQ(usage.expanded, 4);
    EXPECT_EQ(usage.rescored, 4);
    EXPECT_EQ(pool_->usedBytes(), retained);
  }
}

TEST_F(ArtifactVectorSearchTest, UnfilteredLocatorDomainRetainsOnlyOrdinalToPhysicalMapping) {
  auto tracked = source();
  const auto trackedBytes = pool_->usedBytes();
  tracked.reset();
  auto search = std::make_unique<ArtifactVectorSearch>(objects_, 4, bytes_, *resource_, [] {}, nullptr,
      ArtifactVectorSearch::LocatorMode::UNFILTERED);
  ASSERT_EQ(search->rowCount(), 4);
  EXPECT_LE(pool_->usedBytes(), trackedBytes);
  EXPECT_THROW(search->addEligible(3), std::logic_error);
  VectorSearchUsage usage;
  EXPECT_THROW(search->search(query_, {1, 4, 4}, usage, [] {}), std::logic_error);
  auto result = search->searchUnfiltered(query_, 4, 2, 4, [] {});
  EXPECT_EQ(std::vector<uint64_t>(result.begin(), result.end()), exact({3, 9, 23, 17}, 2));
}

TEST_F(ArtifactVectorSearchTest, ValidChecksumCannotHideNonFiniteRawVectorFromExactRescore) {
  auto corrupt = objects_;
  auto raw = directory_ / "nonfinite.vecs";
  std::filesystem::copy_file(graph_.string() + ".vecs", raw);
  {
    std::fstream output(raw, std::ios::in | std::ios::out | std::ios::binary);
    const std::array<char, 4> nan{0, 0, static_cast<char>(0xc0), static_cast<char>(0x7f)};
    output.write(nan.data(), nan.size());
    ASSERT_TRUE(output.good());
  }
  corrupt[1].set_opaque_uri(raw.string());
  corrupt[1].mutable_checksum()->set_digest(digest(raw));
  ArtifactVectorSearch search(corrupt, 4, bytes_, *resource_, [] {}, nullptr,
      ArtifactVectorSearch::LocatorMode::UNFILTERED);
  EXPECT_THROW(search.searchUnfiltered(query_, 4, 2, 4, [] {}), std::runtime_error);
}

TEST_F(ArtifactVectorSearchTest, FewerEligibleRowsThanKAreACompletePopulationAndQuotaCannotExpand) {
  auto search = source();
  search->addEligible(17);
  VectorSearchUsage usage;
  auto output = search->search(query_, {3, 4, 4}, usage, [] {});
  EXPECT_EQ(std::vector<uint64_t>(output.begin(), output.end()), exact({17}, 3));
  EXPECT_EQ(usage.rescored, 1);
  EXPECT_THROW(search->search(query_, {3, 4, 4}, usage, [] {}), std::runtime_error);
  EXPECT_THROW(search->addEligible(17), std::runtime_error);
  EXPECT_THROW(search->addEligible(999), std::runtime_error);
}

TEST_F(ArtifactVectorSearchTest, ActualColdMaterializationAndWarmHitConsumeOneSharedGrant) {
  auto owner = std::make_shared<resource::TaskObjectReadBudget>(bytes_);
  auto cold = std::make_unique<ArtifactVectorSearch>(objects_, 4, bytes_, *resource_, [] {}, owner);
  EXPECT_EQ(cold->downloadedBytes(), bytes_);
  EXPECT_EQ(owner->requestedBytes(), bytes_);
  auto warm = std::make_unique<ArtifactVectorSearch>(objects_, 4, 0, *resource_, [] {}, owner);
  EXPECT_EQ(warm->downloadedBytes(), 0);
  EXPECT_EQ(owner->requestedBytes(), bytes_);
  EXPECT_EQ(owner->activeReads(), 0);
  EXPECT_THROW(owner->begin(1), std::runtime_error);
}

TEST_F(ArtifactVectorSearchTest, CancellationDuringRealGraphWorkUnwindsOperatorChargedBuffers) {
  auto search = source();
  for (auto position : positions_) search->addEligible(position);
  const auto retained = pool_->usedBytes();
  int checkpoints = 0;
  folly::CancellationSource cancellation;
  const auto token = cancellation.getToken();
  VectorSearchUsage usage;
  EXPECT_THROW(search->search(query_, {3, 4, 4}, usage, [&] {
    if (++checkpoints == 4) cancellation.requestCancellation();
    if (token.isCancellationRequested()) throw std::runtime_error("Owned task cancellation");
  }), std::runtime_error);
  EXPECT_EQ(pool_->usedBytes(), retained);
  search.reset();
  EXPECT_EQ(pool_->usedBytes(), 0);
}

TEST_F(ArtifactVectorSearchTest, CorruptRealRawBytesAndInvalidLocatorBundleFailBeforeSearch) {
  auto corrupt = objects_;
  corrupt[1].mutable_checksum()->set_digest(std::string(32, 'x'));
  EXPECT_THROW(ArtifactVectorSearch(corrupt, 4, bytes_, *resource_, [] {}), std::runtime_error);
  EXPECT_EQ(pool_->usedBytes(), 0);
  auto locators = directory_ / "duplicated.locators";
  RowLocatorSidecar::writePhysicalRowPositions(locators.string(), std::array<uint64_t, 4>{3, 3, 23, 17});
  corrupt = objects_;
  corrupt[2].set_opaque_uri(locators.string());
  corrupt[2].mutable_checksum()->set_digest(digest(locators));
  EXPECT_THROW(ArtifactVectorSearch(corrupt, 4, bytes_, *resource_, [] {}), std::runtime_error);
  EXPECT_EQ(pool_->usedBytes(), 0);
  EXPECT_THROW(ArtifactVectorSearch(corrupt, 4, bytes_, *resource_, [] {}, nullptr,
      ArtifactVectorSearch::LocatorMode::UNFILTERED), std::runtime_error);
  EXPECT_EQ(pool_->usedBytes(), 0);
}

}  // namespace
}  // namespace pangrova::artifact::test
