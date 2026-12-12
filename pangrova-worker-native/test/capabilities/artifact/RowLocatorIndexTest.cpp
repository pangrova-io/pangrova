// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <limits>
#include <numeric>
#include <new>
#include <stdexcept>
#include <utility>
#include <vector>

#include "TestTempDirectory.h"
#include "capabilities/artifact/ArtifactRowEligibility.h"
#include "capabilities/artifact/RowLocatorIndex.h"
#include "capabilities/artifact/RowLocatorSidecar.h"

namespace pangrova::artifact::test {
namespace {

class CountingOwner final : public resource::OwnerMemoryResource {
 public:
  explicit CountingOwner(size_t limit = std::numeric_limits<size_t>::max()) : limit_(limit) {}
  size_t used() const { return used_; }
  size_t peak() const { return peak_; }

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    if (bytes > limit_ - used_) throw std::bad_alloc();
    auto* result = resource::standaloneHeapResource().allocate(bytes, alignment);
    used_ += bytes;
    peak_ = std::max(peak_, used_);
    return result;
  }
  void do_deallocate(void* pointer, size_t bytes, size_t alignment) override {
    resource::standaloneHeapResource().deallocate(pointer, bytes, alignment);
    used_ -= bytes;
  }
  bool do_is_equal(const resource::OwnerMemoryResource& other) const noexcept override {
    return this == &other;
  }

  size_t limit_;
  size_t used_{0};
  size_t peak_{0};
};

ArtifactSourceScope eligibilityScope() {
  return {{"index", "generation-1", "immutable-source-1", "cat.db.items", "snapshot-1"},
      "object-a", "locator-a"};
}

TEST(ArtifactRowEligibilityTest, ExactSourceScopeAndImmutableOrdinalMask) {
  pangrova::test::TestTempDirectory directory;
  const auto path = (directory.path() / "locators").string();
  const std::vector<uint64_t> positions{23, 0, 17, 7, 9};
  RowLocatorSidecar::writePhysicalRowPositions(path, positions);
  CountingOwner owner;
  {
    ArtifactRowEligibility eligibility(eligibilityScope(), path, positions.size(), owner, [] {});
    EXPECT_THROW(eligibility.mask(), std::logic_error);
    EXPECT_THROW(eligibility.positions(), std::logic_error);
    EXPECT_THROW(eligibility.add({"immutable-source-2", "cat.db.items", "snapshot-1", "object-a", 17}),
        std::invalid_argument);
    EXPECT_THROW(eligibility.add({"immutable-source-1", "cat.db.items", "snapshot-2", "object-a", 17}),
        std::invalid_argument);
    EXPECT_THROW(eligibility.add({"immutable-source-1", "cat.db.items", "snapshot-1", "object-b", 17}),
        std::invalid_argument);
    EXPECT_EQ(eligibility.eligibleCount(), 0);
    const EligibleSourceRow first{"immutable-source-1", "cat.db.items", "snapshot-1", "object-a", 17};
    eligibility.add(first);
    eligibility.add({"immutable-source-1", "cat.db.items", "snapshot-1", "object-a", 0});
    EXPECT_THROW(eligibility.add(first), std::runtime_error);
    EXPECT_THROW(eligibility.add({"immutable-source-1", "cat.db.items", "snapshot-1", "object-a", 999}),
        std::runtime_error);
    EXPECT_EQ(eligibility.eligibleCount(), 2);
    eligibility.seal();
    eligibility.seal();
    EXPECT_EQ(std::vector<uint8_t>(eligibility.mask().begin(), eligibility.mask().end()),
        (std::vector<uint8_t>{0, 1, 1, 0, 0}));
    EXPECT_EQ(std::vector<uint64_t>(eligibility.positions().begin(), eligibility.positions().end()), positions);
    EXPECT_THROW(eligibility.add(first), std::logic_error);
    EXPECT_EQ(eligibility.rowCount(), positions.size());
    // Positions, sparse inverse pairs and the single ordinal membership array.
    EXPECT_EQ(owner.used(), positions.size() * (sizeof(uint64_t) + sizeof(uint64_t) + sizeof(size_t) + 1));
  }
  EXPECT_EQ(owner.used(), 0);
}

TEST(ArtifactRowEligibilityTest, AllocationDenialAndCancellationReleaseTheSameOwner) {
  pangrova::test::TestTempDirectory directory;
  const auto path = (directory.path() / "locators").string();
  std::vector<uint64_t> positions(128);
  std::iota(positions.begin(), positions.end(), uint64_t{0});
  RowLocatorSidecar::writePhysicalRowPositions(path, positions);
  CountingOwner bounded(positions.size() * sizeof(uint64_t));
  EXPECT_THROW(ArtifactRowEligibility(eligibilityScope(), path, positions.size(), bounded, [] {}), std::bad_alloc);
  EXPECT_EQ(bounded.used(), 0);
  CountingOwner cancelled;
  size_t calls = 0;
  EXPECT_THROW(ArtifactRowEligibility(eligibilityScope(), path, positions.size(), cancelled, [&] {
    if (++calls == 64) throw std::runtime_error("cancelled");
  }), std::runtime_error);
  EXPECT_EQ(cancelled.used(), 0);
  EXPECT_THROW(ArtifactRowEligibility(eligibilityScope(), path, 0, cancelled, [] {}), std::invalid_argument);
  EXPECT_EQ(cancelled.used(), 0);
}

TEST(RowLocatorIndexTest, ContiguousAndGappedPositionsRequireOnlyForwardArray) {
  pangrova::test::TestTempDirectory directory;
  const auto path = (directory.path() / "locators").string();
  constexpr auto max = static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
  for (const auto& positions : {std::array<uint64_t, 4>{max - 3, max - 2, max - 1, max},
                                std::array<uint64_t, 4>{0, 7, 1ULL << 42, max}}) {
    RowLocatorSidecar::writePhysicalRowPositions(path, positions);
    CountingOwner owner(positions.size() * sizeof(uint64_t));
    {
      RowLocatorIndex index(owner);
      index.load(path, positions.size(), RowLocatorIndex::Lookup::BIDIRECTIONAL, [] {});
      EXPECT_EQ(index.size(), positions.size());
      EXPECT_EQ(owner.used(), positions.size() * sizeof(uint64_t));
      EXPECT_EQ(owner.peak(), owner.used());
      for (size_t node = 0; node < positions.size(); ++node) {
        EXPECT_EQ(index.positionForNode(node), positions[node]);
        EXPECT_EQ(index.nodeForPosition(positions[node]), node);
      }
      EXPECT_FALSE(index.nodeForPosition(max + 1));
      EXPECT_FALSE(index.nodeForPosition(1));
    }
    EXPECT_EQ(owner.used(), 0);
  }
}

TEST(RowLocatorIndexTest, SparseUnorderedPositionsRetainOnePairArrayAndOriginalOrdinals) {
  pangrova::test::TestTempDirectory directory;
  const auto path = (directory.path() / "locators").string();
  const std::vector<uint64_t> positions{23, 0, 17, 7, 9};
  RowLocatorSidecar::writePhysicalRowPositions(path, positions);
  const auto required = positions.size() * (sizeof(uint64_t) + sizeof(std::pair<uint64_t, size_t>));
  CountingOwner owner(required);
  {
    RowLocatorIndex index(owner);
    index.load(path, positions.size(), RowLocatorIndex::Lookup::BIDIRECTIONAL, [] {});
    EXPECT_EQ(owner.used(), required);
    for (size_t node = 0; node < positions.size(); ++node) {
      EXPECT_EQ(index.positionForNode(node), positions[node]);
      EXPECT_EQ(index.nodeForPosition(positions[node]), node);
    }
    EXPECT_FALSE(index.nodeForPosition(8));
  }
  EXPECT_EQ(owner.used(), 0);

  {
    RowLocatorIndex index(owner);
    index.load(path, positions.size(), RowLocatorIndex::Lookup::FORWARD_ONLY, [] {});
    EXPECT_EQ(owner.used(), positions.size() * sizeof(uint64_t));
    EXPECT_THROW(index.nodeForPosition(23), std::logic_error);
    for (size_t node = 0; node < positions.size(); ++node) {
      EXPECT_EQ(index.positionForNode(node), positions[node]);
    }
  }
  EXPECT_EQ(owner.used(), 0);
}

TEST(RowLocatorIndexTest, DenseUnorderedSpanUsesOnlyCompactDirectSlotsAndRejectsHoles) {
  pangrova::test::TestTempDirectory directory;
  const auto path = (directory.path() / "locators").string();
  const std::array<uint64_t, 4> positions{8, 3, 5, 7};
  RowLocatorSidecar::writePhysicalRowPositions(path, positions);
  const auto required = positions.size() * sizeof(uint64_t) + 6 * sizeof(uint32_t);
  CountingOwner owner(required);
  {
    RowLocatorIndex index(owner);
    index.load(path, positions.size(), RowLocatorIndex::Lookup::BIDIRECTIONAL, [] {});
    EXPECT_EQ(owner.used(), required);
    EXPECT_EQ(owner.peak(), required);
    for (size_t node = 0; node < positions.size(); ++node) {
      EXPECT_EQ(index.positionForNode(node), positions[node]);
      EXPECT_EQ(index.nodeForPosition(positions[node]), node);
    }
    EXPECT_FALSE(index.nodeForPosition(2));
    EXPECT_FALSE(index.nodeForPosition(4));
    EXPECT_FALSE(index.nodeForPosition(6));
    EXPECT_FALSE(index.nodeForPosition(9));
  }
  EXPECT_EQ(owner.used(), 0);
}

TEST(RowLocatorIndexTest, InvalidOrIncompleteLocatorDomainReleasesEveryAllocation) {
  pangrova::test::TestTempDirectory directory;
  const auto path = (directory.path() / "locators").string();
  constexpr auto max = static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
  for (const auto& positions : {std::array<uint64_t, 4>{1, 3, 2, 1},
                                std::array<uint64_t, 4>{0, 1, 1, 4},
                                std::array<uint64_t, 4>{0, 1, 2, max + 1}}) {
    RowLocatorSidecar::writePhysicalRowPositions(path, positions);
    for (auto mode : {RowLocatorIndex::Lookup::FORWARD_ONLY, RowLocatorIndex::Lookup::BIDIRECTIONAL}) {
      CountingOwner owner;
      RowLocatorIndex index(owner);
      EXPECT_THROW(index.load(path, positions.size(), mode, [] {}), std::runtime_error);
      EXPECT_EQ(index.size(), 0);
      EXPECT_EQ(owner.used(), 0);
    }
  }
  RowLocatorSidecar::writePhysicalRowPositions(path, std::array<uint64_t, 4>{2, 0, 1, 3});
  CountingOwner limited(4 * sizeof(uint64_t));
  RowLocatorIndex index(limited);
  EXPECT_THROW(index.load(path, 4, RowLocatorIndex::Lookup::BIDIRECTIONAL, [] {}), std::bad_alloc);
  EXPECT_EQ(limited.used(), 0);
  CountingOwner enough;
  RowLocatorIndex incomplete(enough);
  EXPECT_THROW(incomplete.load(path, 5, RowLocatorIndex::Lookup::FORWARD_ONLY, [] {}), std::runtime_error);
  EXPECT_EQ(enough.used(), 0);
}

TEST(RowLocatorIndexTest, CancellationDuringInverseConstructionReleasesOwnerAndDoesNotPublish) {
  pangrova::test::TestTempDirectory directory;
  const auto path = (directory.path() / "locators").string();
  for (uint64_t stride : {1ULL, 100ULL}) {
    std::vector<uint64_t> positions;
    constexpr size_t count = 8192;
    for (size_t i = count; i > 0; --i) positions.push_back(i * stride);
    RowLocatorSidecar::writePhysicalRowPositions(path, positions);
    CountingOwner owner;
    RowLocatorIndex index(owner);
    // Stop after the real inverse allocation rather than relying on a
    // particular number of read-window or validation callbacks.
    EXPECT_THROW(index.load(path, count, RowLocatorIndex::Lookup::BIDIRECTIONAL, [&] {
      if (owner.used() > count * sizeof(uint64_t)) throw std::runtime_error("cancelled");
    }), std::runtime_error);
    EXPECT_EQ(index.size(), 0);
    EXPECT_EQ(owner.used(), 0);
    index.load(path, count, RowLocatorIndex::Lookup::BIDIRECTIONAL, [] {});
    EXPECT_EQ(index.nodeForPosition(count * stride), 0);
    EXPECT_EQ(index.nodeForPosition(stride), count - 1);
    EXPECT_THROW(index.load(path, count, RowLocatorIndex::Lookup::FORWARD_ONLY, [] {}), std::logic_error);
  }
}

}  // namespace
}  // namespace pangrova::artifact::test
