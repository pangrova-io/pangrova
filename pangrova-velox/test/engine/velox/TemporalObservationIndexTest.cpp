#include <gtest/gtest.h>

#include <limits>
#include <stdexcept>
#include <vector>

#include "capabilities/temporal/TemporalObservationIndex.h"

namespace pangrova::temporal {
namespace {

TEST(TemporalObservationIndexTest, MatchesOnlyExactGroupAndRemainsInvariantUnderInputReordering) {
  const std::vector<TemporalObservation> unordered{
      {{{2, 1}, 103}, 0, 1, 4},
      {{{1, 1}, 95}, 2, 1, 2},
      {{{1, 1}, 95}, 1, 2, 3},
      {{{1, 1}, 95}, 1, 1, 5},
      {{{1, 1}, 105}, 0, 1, 1}};
  TemporalObservationIndex original(unordered, 2, 100);
  auto reordered = unordered;
  std::reverse(reordered.begin(), reordered.end());
  TemporalObservationIndex reshuffled(std::move(reordered), 2, 100);
  for (const auto* index : {&original, &reshuffled}) {
    EXPECT_EQ(index->find({{1, 1}, 100}, TemporalLookupMode::kAtOrBefore, 5), 5);
    EXPECT_EQ(index->find({{1, 1}, 100}, TemporalLookupMode::kNearest, 5), 5);
    EXPECT_EQ(index->find({{1, 1}, 101}, TemporalLookupMode::kNearest, 5), 1);
    EXPECT_FALSE(index->find({{1, 1}, 101}, TemporalLookupMode::kAtOrBefore, 5));
    EXPECT_FALSE(index->find({{1, 2}, 100}, TemporalLookupMode::kNearest, 500));
  }
}

TEST(TemporalObservationIndexTest, UsesExactDistanceAndEarlierTieNearBothSignedExtremes) {
  constexpr auto max = std::numeric_limits<int64_t>::max();
  constexpr auto min = std::numeric_limits<int64_t>::min();
  TemporalObservationIndex index(
      {{{{1}, max}, 1, 1, 1}, {{{1}, max - 4}, 1, 2, 2}, {{{2}, min}, 1, 1, 3}}, 1, 3);
  EXPECT_EQ(index.find({{1}, max - 2}, TemporalLookupMode::kNearest, 5), 2);
  EXPECT_EQ(index.find({{2}, max}, TemporalLookupMode::kAtOrBefore,
                std::numeric_limits<uint64_t>::max()), 3);
  EXPECT_FALSE(index.find({{2}, max}, TemporalLookupMode::kAtOrBefore,
                   std::numeric_limits<uint64_t>::max() - 1));
}

TEST(TemporalObservationIndexTest, RejectsDuplicateStableObservationAndWrongBounds) {
  const std::vector<TemporalObservation> observations{{{{1}, 0}, 2, 3, 4}, {{{1}, 0}, 2, 3, 5}};
  EXPECT_THROW(TemporalObservationIndex(observations, 1, 2), std::invalid_argument);
  EXPECT_THROW(TemporalObservationIndex(observations, 2, 2), std::invalid_argument);
  EXPECT_THROW(TemporalObservationIndex(observations, 1, 1), std::invalid_argument);
}

} // namespace
} // namespace pangrova::temporal
