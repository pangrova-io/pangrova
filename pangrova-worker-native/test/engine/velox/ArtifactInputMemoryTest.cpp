// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <new>
#include <stdexcept>
#include <unordered_map>
#include <vector>

#include "engine/velox/plan/ArtifactInputMemory.h"

namespace pangrova::velox::test {
namespace {

class CountingOwner final : public resource::OwnerMemoryResource {
 public:
  uint64_t live{0};
  uint64_t peak{0};
  size_t allocations{0};
  bool fail_next{false};

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    if (fail_next) {
      fail_next = false;
      throw std::bad_alloc();
    }
    void* result = resource::standaloneHeapResource().allocate(bytes, alignment);
    EXPECT_TRUE(outstanding_.emplace(result, bytes).second);
    live += bytes;
    peak = std::max(peak, live);
    ++allocations;
    return result;
  }

  void do_deallocate(void* pointer, size_t bytes, size_t alignment) override {
    EXPECT_EQ(outstanding_.at(pointer), bytes);
    resource::standaloneHeapResource().deallocate(pointer, bytes, alignment);
    outstanding_.erase(pointer);
    live -= bytes;
  }

  bool do_is_equal(const resource::OwnerMemoryResource& other) const noexcept override {
    return this == &other;
  }

  std::unordered_map<void*, size_t> outstanding_;
};

TEST(ArtifactInputMemoryTest, ChargesOldAndNewCapacityAndUsesExactGrowthWhenSlackDoesNotFit) {
  CountingOwner owner;
  ArtifactInputMemory memory(owner, 88);
  {
    resource::OwnerVector<float> values(&memory);
    memory.reserveDenseRows(values, 5, 2, 0);
    values.resize(10, 1.25F);
    EXPECT_EQ(memory.liveBytes(), values.capacity() * sizeof(float));
    const auto old_bytes = memory.liveBytes();
    // The preferred 2x capacity cannot fit the old+new overlap; the exact
    // next batch does fit, even with pessimistic locator headroom.
    memory.reserveDenseRows(values, 1, 2, std::numeric_limits<uint64_t>::max());
    EXPECT_GE(values.capacity(), 12);
    EXPECT_EQ(memory.liveBytes(), values.capacity() * sizeof(float));
    EXPECT_EQ(memory.peakBytes(), old_bytes + memory.liveBytes());
    EXPECT_EQ(memory.peakBytes(), owner.peak);
    EXPECT_LE(memory.peakBytes(), 88);
    ASSERT_EQ(values.size(), 10);
    for (float value : values) {
      EXPECT_EQ(value, 1.25F);
    }
  }
  EXPECT_EQ(memory.liveBytes(), 0);
  EXPECT_EQ(owner.live, 0);
}

TEST(ArtifactInputMemoryTest, UnavoidableOverlapAndAllocatorFailureNeverLoseRetainedRows) {
  CountingOwner owner;
  {
    ArtifactInputMemory memory(owner, 87);
    resource::OwnerVector<float> values(&memory);
    memory.reserveDenseRows(values, 5, 2, 0);
    values.resize(10, -0.0F);
    const auto before = memory.liveBytes();
    const auto allocations = owner.allocations;
    EXPECT_THROW(memory.reserveDenseRows(values, 1, 2, 0), std::runtime_error);
    EXPECT_EQ(memory.liveBytes(), before);
    EXPECT_EQ(owner.allocations, allocations);
    EXPECT_EQ(values.size(), 10);
    EXPECT_EQ(std::bit_cast<uint32_t>(values.front()), 0x80000000U);
  }
  EXPECT_EQ(owner.live, 0);
  {
    ArtifactInputMemory memory(owner, 1024);
    resource::OwnerVector<float> values(&memory);
    memory.reserveDenseRows(values, 1, 4, 0);
    values.resize(4, 7.0F);
    const auto before = memory.liveBytes();
    owner.fail_next = true;
    EXPECT_THROW(memory.reserveDenseRows(values, 5, 4, 0), std::bad_alloc);
    EXPECT_EQ(memory.liveBytes(), before);
    EXPECT_EQ(owner.live, before);
    EXPECT_EQ(values.size(), 4);
    EXPECT_EQ(values.back(), 7.0F);
    memory.reserveDenseRows(values, 5, 4, 0);
    EXPECT_GE(values.capacity(), 24);
    EXPECT_THROW(memory.reserveDenseRows(values, 1, 0, 0), std::invalid_argument);
    EXPECT_THROW(memory.reserveDenseRows(values, std::numeric_limits<size_t>::max(), 2, 0),
                 std::invalid_argument);
    resource::OwnerVector<float> other(&owner);
    EXPECT_THROW(memory.reserveDenseRows(other, 1, 4, 0), std::invalid_argument);
  }
  EXPECT_EQ(owner.live, 0);
}

TEST(ArtifactInputMemoryTest, HashRehashAndLocatorGrowthAreChargedToTheSameOwner) {
  CountingOwner owner;
  ArtifactInputMemory memory(owner, 512 * 1024);
  {
    resource::OwnerVector<uint64_t> positions(&memory);
    resource::OwnerUnorderedSet<uint64_t> unique{resource::OwnerAllocator<uint64_t>(&memory)};
    for (uint64_t position = 0; position < 1000; ++position) {
      positions.push_back(position * 7);
      EXPECT_TRUE(unique.emplace(position * 7).second);
    }
    const auto old_live = memory.liveBytes();
    unique.rehash(unique.bucket_count() * 3);
    EXPECT_EQ(memory.liveBytes(), owner.live);
    EXPECT_EQ(memory.peakBytes(), owner.peak);
    EXPECT_GT(memory.peakBytes(), old_live);
    EXPECT_GT(memory.peakBytes(), memory.liveBytes());
    EXPECT_FALSE(unique.emplace(7).second);
    EXPECT_EQ(positions.size(), 1000);
    EXPECT_EQ(unique.size(), 1000);
  }
  EXPECT_EQ(memory.liveBytes(), 0);
  EXPECT_EQ(owner.live, 0);
}

TEST(ArtifactInputMemoryTest, MixedAndAllNullRowsKeepTheirExactDenseBitsAndPhysicalLocators) {
  for (bool all_null : {false, true}) {
    CountingOwner owner;
    ArtifactInputMemory memory(owner, 8 * 1024 * 1024);
    constexpr size_t dimension = 17;
    constexpr size_t count = 1025;
    {
      resource::OwnerVector<float> values(&memory);
      resource::OwnerVector<uint8_t> validity(&memory);
      resource::OwnerVector<uint64_t> positions(&memory);
      resource::OwnerUnorderedSet<uint64_t> unique{resource::OwnerAllocator<uint64_t>(&memory)};
      std::vector<float> expected;
      std::vector<uint8_t> expected_validity;
      for (size_t begin = 0; begin < count;) {
        const size_t rows = std::min(count - begin, 1 + (begin % 37));
        memory.reserveDenseRows(values, rows, dimension, artifactLocatorHeadroom(begin + rows));
        for (size_t row = begin; row < begin + rows; ++row) {
          const bool is_null = all_null || row % 11 == 0;
          EXPECT_TRUE(unique.emplace(row * 13).second);
          positions.push_back(row * 13);
          validity.push_back(is_null ? 0 : 1);
          expected_validity.push_back(is_null ? 0 : 1);
          if (is_null) {
            expected.resize(expected.size() + dimension, 0.0F);
            values.resize(values.size() + dimension, 0.0F);
          } else {
            // Baseline non-DiskANN materialization reserved exactly one row.
            expected.reserve(expected.size() + dimension);
            for (size_t column = 0; column < dimension; ++column) {
              const float value = column == 0 ? -0.0F : static_cast<float>(row + column) / 7.0F;
              expected.push_back(value);
              values.push_back(value);
            }
          }
        }
        begin += rows;
      }
      ASSERT_EQ(values.size(), expected.size());
      ASSERT_EQ(validity.size(), expected_validity.size());
      for (size_t i = 0; i < values.size(); ++i) {
        EXPECT_EQ(std::bit_cast<uint32_t>(values[i]), std::bit_cast<uint32_t>(expected[i]));
      }
      for (size_t row = 0; row < count; ++row) {
        EXPECT_EQ(positions[row], row * 13);
        EXPECT_EQ(validity[row], expected_validity[row]);
      }
      EXPECT_EQ(memory.peakBytes(), owner.peak);
      EXPECT_LE(memory.peakBytes(), 8 * 1024 * 1024);
    }
    EXPECT_EQ(memory.liveBytes(), 0);
    EXPECT_EQ(owner.live, 0);
  }
}

}  // namespace
}  // namespace pangrova::velox::test
