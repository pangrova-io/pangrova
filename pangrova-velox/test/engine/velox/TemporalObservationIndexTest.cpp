#include <gtest/gtest.h>

#include <algorithm>
#include <limits>
#include <optional>
#include <random>
#include <stdexcept>
#include <tuple>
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

TEST(TemporalObservationIndexTest, MatchesExhaustiveIndependentOracleAcrossSortedNeighborBoundaries) {
  std::mt19937 generator(54321);
  std::uniform_int_distribution<int> instant(-25, 25);
  std::vector<TemporalObservation> rows;
  for (uint64_t index = 0; index < 300; ++index) {
    rows.push_back({{{static_cast<int64_t>(index % 3)}, instant(generator)},
                    static_cast<int64_t>(index % 11), static_cast<int64_t>(index), index});
  }
  TemporalObservationIndex index(rows, 1, 300);
  for (int64_t group = 0; group < 4; ++group) {
    for (int64_t tick = -30; tick <= 30; ++tick) {
      for (auto mode : {TemporalLookupMode::kAtOrBefore, TemporalLookupMode::kNearest}) {
        for (int64_t tolerance : {0, 1, 4, 61}) {
          const TemporalObservation* winner = nullptr;
          std::tuple<int64_t, int64_t, int64_t, int64_t> best;
          for (const auto& row : rows) {
            if (row.event.group != std::vector<int64_t>{group} ||
                (mode == TemporalLookupMode::kAtOrBefore && row.event.time_ns > tick)) {
              continue;
            }
            const auto signed_distance = tick - row.event.time_ns;
            const auto distance = signed_distance < 0 ? -signed_distance : signed_distance;
            const auto rank = std::make_tuple(distance, row.event.time_ns, row.sequence, row.id);
            if (distance <= tolerance && (!winner || rank < best)) {
              best = rank;
              winner = &row;
            }
          }
          const auto expected = winner ? std::optional<uint64_t>{winner->source_row} : std::nullopt;
          EXPECT_EQ(index.find({{group}, tick}, mode, tolerance), expected);
        }
      }
    }
  }
}

TEST(TemporalObservationIndexTest, PerHomeHaloMatchesCompleteIndependentOracle) {
  std::mt19937_64 generator(517);
  std::vector<TemporalObservation> observations;
  for (uint64_t index = 0; index < 350; ++index) {
    observations.push_back({{{static_cast<int64_t>(index % 4), static_cast<int64_t>((index / 4) % 2)},
                            static_cast<int64_t>(generator() % 1001) - 500},
                            static_cast<int64_t>(index % 7), static_cast<int64_t>(index), index});
  }

  constexpr int64_t width = 50;
  constexpr int64_t tolerance = 12;
  size_t comparisons = 0;
  // Compare each independently ordered home interval with the complete input
  // oracle. This exercises the selector, not the physical shuffle or planner.
  for (int64_t bucket = -10; bucket <= 10; ++bucket) {
    const auto start = bucket * width;
    std::vector<TemporalObservation> halo;
    for (const auto& observation : observations) {
      if (observation.event.time_ns >= start - tolerance &&
          observation.event.time_ns < start + width + tolerance) {
        halo.push_back(observation);
      }
    }
    std::shuffle(halo.begin(), halo.end(), generator);
    TemporalObservationIndex index(halo, 2, observations.size());
    for (int64_t tick = start; tick < start + width; ++tick) {
      for (int64_t group = 0; group < 4; ++group) {
        for (int64_t subgroup = 0; subgroup < 2; ++subgroup) {
          const std::vector<int64_t> key{group, subgroup};
          for (auto mode : {TemporalLookupMode::kAtOrBefore, TemporalLookupMode::kNearest}) {
            std::optional<std::tuple<int64_t, int64_t, int64_t, int64_t, uint64_t>> best;
            for (const auto& observation : observations) {
              if (observation.event.group != key) {
                continue;
              }
              const auto delta = observation.event.time_ns - tick;
              if (delta < -tolerance || delta > tolerance ||
                  (mode == TemporalLookupMode::kAtOrBefore && delta > 0)) {
                continue;
              }
              auto rank = std::make_tuple(delta < 0 ? -delta : delta, observation.event.time_ns,
                                          observation.sequence, observation.id, observation.source_row);
              if (!best || rank < *best) {
                best = rank;
              }
            }
            const auto expected = best ? std::optional<uint64_t>{std::get<4>(*best)} : std::nullopt;
            EXPECT_EQ(index.find({key, tick}, mode, tolerance), expected);
            ++comparisons;
          }
        }
      }
    }
  }
  EXPECT_EQ(comparisons, size_t{16800});
}

TEST(TemporalObservationIndexTest, HotTimestampKeepsCanonicalWinnerAndChecksCancellationDuringOrdering) {
  std::vector<TemporalObservation> rows;
  for (int64_t rank = 8192; rank > 0; --rank) {
    rows.push_back({{{1}, 5}, rank, 1, static_cast<uint64_t>(rank)});
  }
  rows.push_back({{{1}, 9}, 0, 1, 8193});
  size_t polls = 0;
  EXPECT_THROW(TemporalObservationIndex(rows, 1, rows.size(), [&] {
    if (++polls == 3) {
      throw std::runtime_error("query cancelled");
    }
  }), std::runtime_error);
  EXPECT_EQ(polls, size_t{3});
  TemporalObservationIndex active(rows, 1, rows.size());
  EXPECT_EQ(active.find({{1}, 7}, TemporalLookupMode::kNearest, 2), 1);
  EXPECT_EQ(active.find({{1}, 8}, TemporalLookupMode::kNearest, 1), 8193);

  // A duplicate that is not the canonical winner must still fail closed.
  rows.push_back({{{1}, 5}, 8192, 1, 9999});
  EXPECT_THROW(TemporalObservationIndex(rows, 1, rows.size()), std::invalid_argument);
}

TEST(TemporalObservationIndexTest, CanonicalSortedRunRetainsWinnersAndRejectsCrossPageLoserDuplicates) {
  detail::CanonicalObservationRun run(2);
  const std::vector<TemporalObservation> first_page{
      {{{1, 8}, 5}, 1, 2, 8},
      {{{1, 8}, 5}, 1, 9, 9},
      {{{1, 8}, 5}, 2, 1, 10}};
  EXPECT_TRUE(run.retain(first_page[0]));
  EXPECT_FALSE(run.retain(first_page[1]));
  EXPECT_FALSE(run.retain(first_page[2]));
  // One duplicate starts a subsequent physical page; it must not be silently ignored as a loser.
  EXPECT_THROW((void) run.retain({{{1, 8}, 5}, 2, 1, 11}), std::invalid_argument);
  EXPECT_TRUE(run.retain({{{1, 8}, 6}, -1, 0, 12}));
  EXPECT_TRUE(run.retain({{{1, 9}, 0}, -1, 0, 13}));
  EXPECT_TRUE(run.retain({{{2, 0}, std::numeric_limits<int64_t>::min()}, 0, 0, 14}));
  EXPECT_THROW((void) run.retain({{{1, 9}, 7}, 0, 0, 15}), std::invalid_argument);
  EXPECT_THROW((void) run.retain({{{2, 0}, std::numeric_limits<int64_t>::min()}, -1, 0, 16}),
               std::invalid_argument);
  EXPECT_THROW((void) run.retain({{{2}, 9}, 0, 0, 17}), std::invalid_argument);
}

TEST(TemporalObservationIndexTest, RejectsDuplicateStableObservationAndWrongBounds) {
  const std::vector<TemporalObservation> observations{{{{1}, 0}, 2, 3, 4}, {{{1}, 0}, 2, 3, 5}};
  EXPECT_THROW(TemporalObservationIndex(observations, 1, 2), std::invalid_argument);
  EXPECT_THROW(TemporalObservationIndex(observations, 2, 2), std::invalid_argument);
  EXPECT_THROW(TemporalObservationIndex(observations, 1, 1), std::invalid_argument);
}

} // namespace
} // namespace pangrova::temporal
