// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <new>
#include <set>
#include <stdexcept>
#include <thread>
#include <vector>

#include "TestTempDirectory.h"
#include "vector/ivfpq/IvfPqIndex.h"

namespace pangrova::vector::ivfpq::test {
namespace {

class CountingOwner final : public resource::OwnerMemoryResource {
 public:
  uint64_t live{0};
  uint64_t peak{0};
  uint64_t allocations{0};
  uint64_t fail_after{std::numeric_limits<uint64_t>::max()};

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    if (allocations == fail_after) throw std::bad_alloc();
    auto* result = resource::standaloneHeapResource().allocate(bytes, alignment);
    live += bytes;
    peak = std::max(peak, live);
    ++allocations;
    return result;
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
constexpr int64_t kDimension = 16;
const IvfPqConfig kConfig{kDimension, 8, 4, 4, 3, 1024};

std::vector<float> sourceVectors() {
  std::vector<float> result(kCount * kDimension);
  for (size_t i = 0; i < result.size(); ++i) {
    result[i] = static_cast<float>((i * 37) % 1039) / 113.0F;
  }
  return result;
}

std::vector<char> readBytes(const std::string& path) {
  std::ifstream input(path, std::ios::binary);
  return {std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
}

TEST(IvfPqBuildAdmissionTest, DeniesBeforeAllocatingAndReleasesScratchAtExactGrant) {
  auto values = sourceVectors();
  constexpr uint64_t retained = 8192;
  const auto grant = IvfPqIndex::estimatePeakBuildBytes(kCount, kDimension, kConfig, retained);
  CountingOwner owner;
  {
    IvfPqIndex index(kConfig, owner);
    EXPECT_THROW(index.build(values.data(), kCount, kDimension,
        {[] {}, grant - 1, retained, 1}), std::runtime_error);
    EXPECT_EQ(owner.allocations, 0);
    EXPECT_EQ(index.size(), 0);
    EXPECT_THROW(index.build(values.data(), kCount, kDimension,
        {[] {}, grant, retained, 0}), std::invalid_argument);
    EXPECT_EQ(owner.allocations, 0);
    EXPECT_THROW(index.build(values.data(), kCount, kDimension,
        {[] { throw std::runtime_error("already cancelled"); }, grant, retained, 1}),
        std::runtime_error);
    EXPECT_EQ(owner.allocations, 0);

    index.build(values.data(), kCount, kDimension, {[] {}, grant, retained, 1});
    EXPECT_EQ(index.size(), kCount);
    EXPECT_LE(owner.peak + retained, grant);
    EXPECT_EQ(owner.live, index.memoryBytes() - sizeof(IvfPqIndex));
    EXPECT_GT(owner.peak, owner.live);
  }
  EXPECT_EQ(owner.live, 0);
  EXPECT_THROW(IvfPqIndex::estimatePeakBuildBytes(kCount, kDimension, kConfig,
      std::numeric_limits<uint64_t>::max()), std::overflow_error);
}

TEST(IvfPqBuildAdmissionTest, CanonicalThreadGrantPreservesByteIdentityAndRank) {
  pangrova::test::TestTempDirectory directory;
  auto values = sourceVectors();
  const auto grant = IvfPqIndex::estimatePeakBuildBytes(kCount, kDimension, kConfig);
  std::vector<char> expected;
  std::vector<IvfPqCandidate> expected_rank;
  for (uint32_t threads : {1U, 2U, 4U}) {
    CountingOwner owner;
    {
      IvfPqIndex index(kConfig, owner);
      std::set<std::thread::id> participating;
      index.build(values.data(), kCount, kDimension, {[&] {
        participating.insert(std::this_thread::get_id());
      }, grant, 0, threads});
      EXPECT_TRUE(participating.contains(std::this_thread::get_id()));
      EXPECT_LE(participating.size(), threads);
      if (threads > 1 && std::thread::hardware_concurrency() > 1) {
        EXPECT_GT(participating.size(), 1);
      }
      const auto path = (directory.path() / ("index-" + std::to_string(threads))).string();
      ASSERT_TRUE(index.save(path));
      const auto rank = index.search(values.data(), 10, 4);
      if (threads == 1) {
        expected = readBytes(path);
        expected_rank = rank;
      } else {
        EXPECT_EQ(readBytes(path), expected);
        ASSERT_EQ(rank.size(), expected_rank.size());
        for (size_t i = 0; i < rank.size(); ++i) {
          EXPECT_EQ(rank[i].node_id, expected_rank[i].node_id);
          EXPECT_EQ(std::bit_cast<uint64_t>(rank[i].distance),
                    std::bit_cast<uint64_t>(expected_rank[i].distance));
        }
      }
      EXPECT_LE(owner.peak, grant);
    }
    EXPECT_EQ(owner.live, 0);
  }
}

TEST(IvfPqBuildAdmissionTest, LimitedCandidatesAreCanonicalPrefixOfSameProbedListsAfterReopen) {
  pangrova::test::TestTempDirectory directory;
  constexpr int64_t count = 512;
  constexpr int64_t dimension = 8;
  std::vector<float> values(count * dimension);
  for (int64_t row = 0; row < count; ++row) {
    for (int64_t d = 0; d < dimension; ++d) {
      values[row * dimension + d] = float(((row * 13 + d * 3) % 23) + ((row / 11) % 3) * 5) - 11.0f;
    }
  }
  std::vector<float> zero(dimension);
  for (const auto metric : {DistanceMetric::L2, DistanceMetric::COSINE, DistanceMetric::INNER_PRODUCT}) {
    const IvfPqConfig config{dimension, 8, 2, 1, 3, 256, metric};
    const auto grant = IvfPqIndex::estimatePeakBuildBytes(count, dimension, config);
    IvfPqIndex built(config);
    built.build(values.data(), count, dimension, {[] {}, grant, 0, 1});
    const auto path = (directory.path() / ("canonical-" + std::to_string(static_cast<int>(metric)))).string();
    ASSERT_TRUE(built.save(path));
    IvfPqIndex restored(config);
    ASSERT_TRUE(restored.load(path, grant));
    CountingOwner owner;
    for (const auto* query : {zero.data(), values.data(),
                             values.data() + 17 * dimension, values.data() + 113 * dimension}) {
      for (int64_t probes : {1, 2, 4, 8}) {
        const auto all = restored.search(query, count, probes);
        for (int64_t limit : {1, 3, 7, 16, 32}) {
          {
            const auto actual = restored.search(query, limit, probes, owner, [] {});
            ASSERT_EQ(actual.size(), std::min(static_cast<size_t>(limit), all.size()));
            for (size_t i = 0; i < actual.size(); ++i) {
              EXPECT_EQ(actual[i].node_id, all[i].node_id);
              EXPECT_EQ(std::bit_cast<uint64_t>(actual[i].distance),
                        std::bit_cast<uint64_t>(all[i].distance));
            }
          }
          EXPECT_EQ(owner.live, 0);
        }
      }
    }
  }
}

TEST(IvfPqBuildAdmissionTest, ShortEmptyAndDenseListsPreserveExactApproximateRankAfterReopen) {
  pangrova::test::TestTempDirectory directory;
  // A valid small tail index can have fewer rows than coarse centroids.
  // Duplicate vectors create occupied lists of 4, 8 and 20 rows, with
  // residuals exactly zero, and the remaining coarse lists are empty.
  constexpr int64_t count = 32;
  constexpr int64_t dimension = 4;
  const float rows[3][4] = {{1, 2, 3, 4}, {-2, 1, -3, 2}, {4, 4, 2, 1}};
  std::vector<float> values(count * dimension);
  for (int64_t row = 0; row < count; ++row) {
    std::copy_n(rows[row < 4 ? 0 : row < 12 ? 1 : 2], dimension,
        values.data() + row * dimension);
  }
  const std::vector<std::vector<float>> queries{{0, 0, 0, 0}, {2, -3, 1, 4}, {1, 2, 3, 4}};
  for (const auto metric : {DistanceMetric::L2, DistanceMetric::COSINE, DistanceMetric::INNER_PRODUCT}) {
    const IvfPqConfig config{dimension, 64, 2, 5, 1, count, metric};
    const auto grant = IvfPqIndex::estimatePeakBuildBytes(count, dimension, config);
    IvfPqIndex built(config);
    built.build(values.data(), count, dimension, {[] {}, grant, 0, 1});
    const auto path = (directory.path() / ("mixed-" + std::to_string(static_cast<int>(metric)))).string();
    ASSERT_TRUE(built.save(path));
    IvfPqIndex restored(config);
    ASSERT_TRUE(restored.load(path, grant));

    CountingOwner owner;
    for (const auto& query : queries) {
      std::vector<IvfPqCandidate> expected;
      for (int64_t row = 0; row < count; ++row) {
        expected.push_back({row, metricDistance(metric, query.data(), values.data() + row * dimension,
                                                 dimension)});
      }
      std::sort(expected.begin(), expected.end(), [](const auto& left, const auto& right) {
        return left.distance < right.distance ||
            (left.distance == right.distance && left.node_id < right.node_id);
      });
      size_t callbacks = 0;
      {
        const auto actual = restored.search(query.data(), count, 64, owner, [&] { ++callbacks; });
        ASSERT_EQ(actual.size(), expected.size());
        for (size_t i = 0; i < actual.size(); ++i) {
          EXPECT_EQ(actual[i].node_id, expected[i].node_id);
          EXPECT_NEAR(actual[i].distance, expected[i].distance, 1e-12);
        }
      }
      // Only occupied codes in the short lists and the full codebook in
      // the long list are computed. The previous path evaluates all 4096
      // lookup cells, including the 61 empty lists.
      EXPECT_LT(callbacks, 512);
      EXPECT_EQ(owner.live, 0);
      size_t visited = 0;
      EXPECT_THROW(restored.search(query.data(), count, 64, owner, [&] {
        if (++visited == callbacks / 2) throw std::runtime_error("cancel mixed scan");
      }), std::runtime_error);
      EXPECT_EQ(owner.live, 0);
    }
  }
}

TEST(IvfPqBuildAdmissionTest, TaskOwnedSaveObservesBoundedChunksAndReopensExactIndex) {
  pangrova::test::TestTempDirectory directory;
  constexpr int64_t count = 16'385;
  constexpr int64_t dimension = 16;
  const IvfPqConfig config{dimension, 8, 4, 4, 2, 512};
  std::vector<float> values(count * dimension);
  for (size_t i = 0; i < values.size(); ++i) {
    values[i] = static_cast<float>((i * 37) % 1039) / 113.0F;
  }
  CountingOwner owner;
  IvfPqIndex index(config, owner);
  const auto grant = IvfPqIndex::estimatePeakBuildBytes(count, dimension, config);
  index.build(values.data(), count, dimension, {[] {}, grant, 0, 1});
  const auto expected_path = (directory.path() / "standalone.index").string();
  const auto task_path = (directory.path() / "task.index").string();
  ASSERT_TRUE(index.save(expected_path));
  const auto live = owner.live;
  size_t checkpoints = 0;
  const auto driver = std::this_thread::get_id();
  ASSERT_TRUE(index.save(task_path, [&] {
    EXPECT_EQ(std::this_thread::get_id(), driver);
    ++checkpoints;
  }));
  // 2 boundaries plus 1+1+1+3+2 chunks in the five persisted arrays.
  EXPECT_EQ(checkpoints, 10);
  EXPECT_EQ(owner.live, live);
  EXPECT_EQ(readBytes(task_path), readBytes(expected_path));
  IvfPqIndex restored(config);
  ASSERT_TRUE(restored.load(task_path, grant));
  const auto expected = index.search(values.data(), 32, 4);
  const auto actual = restored.search(values.data(), 32, 4);
  ASSERT_EQ(actual.size(), expected.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    EXPECT_EQ(actual[i].node_id, expected[i].node_id);
    EXPECT_EQ(std::bit_cast<uint64_t>(actual[i].distance),
              std::bit_cast<uint64_t>(expected[i].distance));
  }
}

TEST(IvfPqBuildAdmissionTest, CancellationAndOwnerFailureKeepThePreviousCompleteIndex) {
  pangrova::test::TestTempDirectory directory;
  auto values = sourceVectors();
  CountingOwner owner;
  {
    IvfPqIndex index(kConfig, owner);
    index.build(values.data(), kCount, kDimension);
    const uint64_t retained = owner.live;
    const auto original = (directory.path() / "original.index").string();
    ASSERT_TRUE(index.save(original));
    const auto grant = IvfPqIndex::estimatePeakBuildBytes(kCount, kDimension, kConfig, retained);
    const auto driver = std::this_thread::get_id();
    uint64_t callbacks = 0;
    try {
      index.build(values.data(), kCount, kDimension, {[&] {
        ++callbacks;
        if (std::this_thread::get_id() != driver ||
            (std::thread::hardware_concurrency() <= 1 && callbacks == 3)) {
          throw std::runtime_error("checkpoint revoked");
        }
      }, grant, 0, 4});
      FAIL() << "cancelled build completed";
    } catch (const std::runtime_error& failure) {
      EXPECT_STREQ(failure.what(), "checkpoint revoked");
    }
    EXPECT_EQ(owner.live, retained);
    EXPECT_EQ(index.size(), kCount);

    owner.fail_after = owner.allocations + 3;
    EXPECT_THROW(index.build(values.data(), kCount, kDimension,
        {[] {}, grant, 0, 1}), std::bad_alloc);
    EXPECT_EQ(owner.live, retained);
    const auto after_failure = (directory.path() / "after-failure.index").string();
    ASSERT_TRUE(index.save(after_failure));
    EXPECT_EQ(readBytes(after_failure), readBytes(original));
  }
  EXPECT_EQ(owner.live, 0);
}

}  // namespace
}  // namespace pangrova::vector::ivfpq::test
