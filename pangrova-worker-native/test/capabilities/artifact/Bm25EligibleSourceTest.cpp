// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.
#include <gtest/gtest.h>

#include <bit>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "TestTempDirectory.h"
#include "capabilities/artifact/Bm25EligibleSource.h"
#include "capabilities/artifact/RowLocatorSidecar.h"

namespace pangrova::artifact::test {
namespace {

using text::bm25::Bm25CorpusStats;
using text::bm25::Bm25Segment;
using text::bm25::Bm25SegmentBuilder;

ArtifactGenerationScope generation() {
  return {"index", "generation-1", "immutable-source-1", "cat.db.items", "snapshot-1"};
}

ArtifactSourceScope source(const std::string& object) {
  return {generation(), object, "locators-" + object};
}

EligibleSourceRow physical(std::string_view object, uint64_t position) {
  return {"immutable-source-1", "cat.db.items", "snapshot-1", object, position};
}

TEST(Bm25EligibleSourceTest, SameCorpusLeaseAndExactPhysicalOrdinalsAreRequired) {
  pangrova::test::TestTempDirectory directory;
  const auto leftPath = (directory.path() / "left.bm25").string();
  const auto rightPath = (directory.path() / "right.bm25").string();
  const auto leftStats = (directory.path() / "left.stats").string();
  const auto rightStats = (directory.path() / "right.stats").string();
  const auto corpusPath = (directory.path() / "corpus.stats").string();
  const auto leftLocators = (directory.path() / "left.locators").string();
  const auto rightLocators = (directory.path() / "right.locators").string();
  Bm25SegmentBuilder left, right;
  left.addDocument("alpha alpha alpha alpha alpha");
  left.addDocument("alpha beta");
  left.addDocument("alpha beta");
  right.addDocument("alpha beta");
  right.addDocument("alpha gamma");
  left.write(leftPath); left.writeStatistics(leftStats);
  right.write(rightPath); right.writeStatistics(rightStats);
  Bm25CorpusStats::mergeSortedShards({leftStats, rightStats}, corpusPath);
  auto stats = std::make_shared<Bm25CorpusStats>(Bm25CorpusStats::load(corpusPath,
      std::numeric_limits<uint64_t>::max()));
  auto corpus = std::make_shared<Bm25CorpusLease>(generation(), "corpus-object", stats);
  // Even identical statistics held under another lease are not the exact task corpus.
  auto unrelated = std::make_shared<Bm25CorpusLease>(generation(), "other-corpus-object", stats);
  const std::vector<uint64_t> aPositions{90, 20, 10}, bPositions{10, 90};
  RowLocatorSidecar::writePhysicalRowPositions(leftLocators, aPositions);
  RowLocatorSidecar::writePhysicalRowPositions(rightLocators, bPositions);
  auto a = std::make_shared<Bm25Segment>(Bm25Segment::load(leftPath, std::numeric_limits<uint64_t>::max()));
  auto b = std::make_shared<Bm25Segment>(Bm25Segment::load(rightPath, std::numeric_limits<uint64_t>::max()));
  auto& owner = resource::standaloneHeapResource();
  Bm25EligibleSource leftSource(source("left"), "postings-left", 3, a, corpus, leftLocators, owner, [] {});
  Bm25EligibleSource rightSource(source("right"), "postings-right", 2, b, corpus, rightLocators, owner, [] {});
  auto query = Bm25CorpusLease::prepare(corpus, {"alpha"}, 1.2, 0.75);
  EXPECT_THROW(leftSource.search(query, 1), std::logic_error);
  EXPECT_THROW(leftSource.addEligible(physical("right", 10)), std::invalid_argument);
  leftSource.addEligible(physical("left", 10));
  leftSource.addEligible(physical("left", 20));
  rightSource.addEligible(physical("right", 10));
  leftSource.seal(); rightSource.seal();
  auto otherQuery = Bm25CorpusLease::prepare(unrelated, {"alpha"}, 1.2, 0.75);
  EXPECT_THROW(leftSource.search(otherQuery, 1), std::invalid_argument);
  auto rankedLeft = leftSource.search(query, 1);
  auto rankedRight = rightSource.search(query, 1);
  ASSERT_EQ(rankedLeft.size(), 1);
  ASSERT_EQ(rankedRight.size(), 1);
  EXPECT_EQ(rankedLeft[0].position, 10);
  EXPECT_EQ(rankedRight[0].position, 10);
  EXPECT_NE(leftSource.scope().source_object_id, rightSource.scope().source_object_id);
  EXPECT_EQ(leftSource.postingsObjectId(), "postings-left");
  auto reference = a->search({"alpha"}, 3, 1.2, 0.75, *stats);
  ASSERT_EQ(reference.size(), 3);
  EXPECT_EQ(std::bit_cast<uint64_t>(rankedLeft[0].score),
      std::bit_cast<uint64_t>(reference[1].score));
  auto wrongGeneration = source("left");
  wrongGeneration.generation.generation = "generation-2";
  EXPECT_THROW(Bm25EligibleSource(wrongGeneration, "postings-left", 3, a, corpus,
      leftLocators, owner, [] {}), std::invalid_argument);
  EXPECT_THROW(Bm25EligibleSource(source("left"), "postings-left", 2, a, corpus,
      leftLocators, owner, [] {}), std::invalid_argument);
  EXPECT_THROW(Bm25EligibleSource(source("left"), "locators-left", 3, a, corpus,
      leftLocators, owner, [] {}), std::invalid_argument);
  EXPECT_THROW(Bm25EligibleSource(source("left"), "postings-left", 0, a, corpus,
      "", owner, [] {}), std::invalid_argument);
}

}  // namespace
}  // namespace pangrova::artifact::test
