// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <random>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "engine/velox/plan/PhysicalRowKeyEncoder.h"
#include "indexing/retrieval/RetrievalFusion.h"

namespace pangrova::velox::test {
namespace {

using retrieval::Candidate;
using retrieval::RetrievalFusion;
using retrieval::ScoreDirection;
using retrieval::SourceConfig;

constexpr size_t kMaxRows = 1'000;
constexpr size_t kMaxFanIn = 8;

std::vector<SourceConfig> twoSources() {
  return {
      {"vector", ScoreDirection::kLowerIsBetter, 0.5},
      {"text", ScoreDirection::kHigherIsBetter, 0.5}};
}

using PhysicalTuple = std::tuple<std::string, std::string, std::string, uint64_t>;

std::string physicalKey(const PhysicalTuple& row) {
  PhysicalRowKeyEncoder encoder;
  encoder.appendText(std::get<0>(row));
  encoder.appendText(std::get<1>(row));
  encoder.appendText(std::get<2>(row));
  return std::move(encoder).finish(std::get<3>(row));
}

TEST(PhysicalRowKeyEncoderTest, PhysicalKeyPreservesIndependentTupleOrderAndIdentity) {
  const std::vector<std::string> values{"a", "aa", "z", std::string("a\0", 2),
      std::string("a\0z", 3), "世界", "é"};
  const std::vector<uint64_t> positions{0, 1, 255, 256,
      static_cast<uint64_t>(std::numeric_limits<int64_t>::max())};
  std::vector<PhysicalTuple> rows;
  for (const auto& source : values) {
    for (const auto& snapshot : values) {
      for (const auto& object : values) {
        for (uint64_t position : positions) rows.emplace_back(source, snapshot, object, position);
      }
    }
  }
  auto ordered = rows;
  std::sort(ordered.begin(), ordered.end()); // Independent tuple lexical order.
  std::mt19937 random(262);
  std::shuffle(rows.begin(), rows.end(), random);
  std::vector<std::pair<std::string, PhysicalTuple>> keys;
  for (const auto& row : rows) keys.emplace_back(physicalKey(row), row);
  std::sort(keys.begin(), keys.end());
  for (size_t index = 0; index < keys.size(); ++index) {
    EXPECT_EQ(keys[index].second, ordered[index]);
    if (index != 0) EXPECT_NE(keys[index].first, keys[index - 1].first);
  }
  EXPECT_THROW(physicalKey({"", "snap", "object", 0}), std::invalid_argument);
  EXPECT_THROW(physicalKey({"source", "snap", "object", std::numeric_limits<uint64_t>::max()}),
               std::invalid_argument);
  PhysicalRowKeyEncoder incomplete;
  incomplete.appendText("table");
  EXPECT_THROW(std::move(incomplete).finish(0), std::invalid_argument);
}

TEST(PhysicalRowKeyEncoderTest, EqualScoresPreserveCanonicalPhysicalRanksAcrossLocalTopKPartitions) {
  std::vector<PhysicalTuple> rows;
  for (std::string object : {"z", "aa", "a", "abc", "b", "zz"}) {
    for (uint64_t position : {0, 9, 256}) rows.emplace_back("table", "snapshot", object, position);
  }
  auto exhaustive = rows;
  std::sort(exhaustive.begin(), exhaustive.end());
  constexpr size_t limit = 5;
  std::mt19937 random(263);
  for (size_t partitions : {1, 2, 4, 8}) {
    std::shuffle(rows.begin(), rows.end(), random);
    std::vector<std::vector<PhysicalTuple>> producers(partitions);
    for (size_t index = 0; index < rows.size(); ++index) producers[index % partitions].push_back(rows[index]);
    std::vector<Candidate> candidates;
    for (auto& producer : producers) {
      std::sort(producer.begin(), producer.end());
      if (producer.size() > limit) producer.resize(limit);
      for (const auto& row : producer) {
        candidates.push_back({physicalKey(row), "text", 5.0, candidates.size()});
        candidates.push_back({physicalKey(row), "vector", 0.25, candidates.size()});
      }
    }
    std::shuffle(candidates.begin(), candidates.end(), random);
    auto result = RetrievalFusion::rrf(candidates, twoSources(), 60, limit, kMaxRows, kMaxFanIn);
    ASSERT_EQ(result.size(), limit);
    for (size_t rank = 0; rank < limit; ++rank) {
      EXPECT_EQ(result[rank].stable_key, physicalKey(exhaustive[rank]));
      EXPECT_NEAR(result[rank].fused_score, 2.0 / (61 + rank), 1e-15);
    }
  }
}

}  // namespace
}  // namespace pangrova::velox::test
