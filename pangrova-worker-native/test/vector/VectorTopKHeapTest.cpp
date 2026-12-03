// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <limits>
#include <random>
#include <stdexcept>
#include <vector>

#include "engine/resource/OwnerMemoryResource.h"
#include "vector/VectorTopKHeap.h"

namespace pangrova::vector::test {
namespace {

TEST(VectorTopKHeapTest, CanonicalIdentityBreaksDistanceTiesBeforeTruncation) {
  std::vector<ScoredRow> rows{
      {400, 1.0}, {10, 1.0}, {300, 1.0}, {0, 1.0},
      {90, -0.0}, {19, 0.0}, {100, -2.0},
      {std::numeric_limits<int64_t>::max(), 1.0}};
  auto expected = rows;
  std::sort(expected.begin(), expected.end(), [](const auto& left, const auto& right) {
    return left.distance != right.distance ? left.distance < right.distance
                                          : left.rowId < right.rowId;
  });
  std::mt19937 random(29);
  for (size_t limit : {1U, 2U, 4U, 8U}) {
    for (size_t round = 0; round < 40; ++round) {
      std::shuffle(rows.begin(), rows.end(), random);
      VectorTopKHeap heap(limit);
      for (const auto& row : rows) heap.push(row.rowId, row.distance);
      const auto actual = heap.drainSorted();
      ASSERT_EQ(actual.size(), limit);
      for (size_t index = 0; index < actual.size(); ++index) {
        EXPECT_EQ(actual[index].rowId, expected[index].rowId);
        EXPECT_EQ(std::bit_cast<uint64_t>(actual[index].distance),
                  std::bit_cast<uint64_t>(expected[index].distance));
      }
    }
  }
}

TEST(VectorTopKHeapTest, OwnedHeapUsesSameFiniteCanonicalRankContract) {
  auto& owner = resource::standaloneHeapResource();
  AllocatedVectorTopKHeap<resource::OwnerAllocator<ScoredRow>> heap(2, &owner);
  heap.push(100, 3.0);
  heap.push(50, 3.0);
  heap.push(0, 3.0);
  EXPECT_THROW(heap.push(1, std::numeric_limits<double>::quiet_NaN()), std::invalid_argument);
  EXPECT_THROW(heap.push(1, std::numeric_limits<double>::infinity()), std::invalid_argument);
  EXPECT_THROW(heap.push(-1, 0.0), std::invalid_argument);
  EXPECT_THROW(VectorTopKHeap(0), std::invalid_argument);
  auto ranked = heap.drainSorted();
  ASSERT_EQ(ranked.size(), 2);
  EXPECT_EQ(ranked[0].rowId, 0);
  EXPECT_EQ(ranked[1].rowId, 50);
}

}  // namespace
}  // namespace pangrova::vector::test
