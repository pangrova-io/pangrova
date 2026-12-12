#include <gtest/gtest.h>

#include <boost/multiprecision/cpp_bin_float.hpp>

#include <algorithm>
#include <cmath>
#include <limits>
#include <map>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "engine/velox/plan/ArtifactInputMemory.h"
#include "indexing/retrieval/RetrievalFusion.h"

namespace pangrova::retrieval::test {
namespace {

constexpr size_t kMaxRows = 1'000;
constexpr size_t kMaxFanIn = 8;

std::vector<SourceConfig> twoSources() {
  return {
      {"vector", ScoreDirection::kLowerIsBetter, 0.5},
      {"text", ScoreDirection::kHigherIsBetter, 0.5}};
}

// Independent oracle: raw differences and the unscaled raw weight sum are
// evaluated with 100 decimal digits and a wider exponent range. This does not
// rely on long double, which has DOUBLE precision/range on Apple arm64.
using HighPrecision = boost::multiprecision::cpp_bin_float_100;

std::map<std::string, HighPrecision> linearOracle(
    const std::vector<Candidate>& candidates,
    const std::vector<SourceConfig>& sources) {
  HighPrecision total_weight = 0;
  for (const auto& source : sources) {
    total_weight += HighPrecision(source.weight);
  }
  std::map<std::string, HighPrecision> scores;
  for (const auto& source : sources) {
    const auto first = std::find_if(
        candidates.begin(), candidates.end(), [&](const Candidate& candidate) {
          return candidate.source_id == source.source_id;
        });
    if (first == candidates.end()) {
      continue;
    }
    HighPrecision low(first->score);
    HighPrecision high(first->score);
    for (const auto& candidate : candidates) {
      if (candidate.source_id == source.source_id) {
        low = std::min(low, HighPrecision(candidate.score));
        high = std::max(high, HighPrecision(candidate.score));
      }
    }
    for (const auto& candidate : candidates) {
      if (candidate.source_id != source.source_id) {
        continue;
      }
      HighPrecision normalized = 1;
      if (low != high) {
        if (source.score_direction == ScoreDirection::kHigherIsBetter) {
          normalized = (HighPrecision(candidate.score) - low) / (high - low);
        } else {
          normalized = (high - HighPrecision(candidate.score)) / (high - low);
        }
      }
      scores[candidate.stable_key] +=
          HighPrecision(source.weight) * normalized / total_weight;
    }
  }
  return scores;
}

void expectLinearOracle(
    const std::vector<Candidate>& candidates,
    const std::vector<SourceConfig>& sources,
    const std::vector<FusedCandidate>& result) {
  const auto expected = linearOracle(candidates, sources);
  ASSERT_EQ(result.size(), expected.size());
  for (const auto& candidate : result) {
    SCOPED_TRACE(candidate.stable_key);
    const auto score = expected.find(candidate.stable_key);
    ASSERT_NE(score, expected.end());
    const double rounded = score->second.convert_to<double>();
    const double tolerance = std::max(
        8.0 * std::numeric_limits<double>::epsilon() * std::abs(rounded),
        4.0 * std::numeric_limits<double>::denorm_min());
    EXPECT_TRUE(std::isfinite(candidate.fused_score));
    EXPECT_GE(candidate.fused_score, 0.0);
    EXPECT_LE(candidate.fused_score,
              1.0 + 8.0 * std::numeric_limits<double>::epsilon());
    EXPECT_NEAR(candidate.fused_score, rounded, tolerance);
  }
}

TEST(RetrievalFusionTest, IndependentRankingAndRepresentativeSurviveRepartition) {
  std::vector<SourceConfig> configs = {
      {"text", ScoreDirection::kHigherIsBetter, .125},
      {"image", ScoreDirection::kLowerIsBetter, .25},
      {"vector", ScoreDirection::kHigherIsBetter, 1.}};
  std::vector<Candidate> rows;
  for (const auto& cfg : configs) {
    for (size_t i = 0; i < 64; ++i) {
      rows.push_back({"k" + std::to_string(i), cfg.source_id,
                      cfg.score_direction == ScoreDirection::kLowerIsBetter ? double(i) : -double(i), rows.size()});
    }
  }
  std::mt19937 rng(417);
  for (int round = 0; round < 100; ++round) {
    std::shuffle(rows.begin(), rows.end(), rng);
    std::shuffle(configs.begin(), configs.end(), rng);
    for (size_t i = 0; i < rows.size(); ++i) rows[i].input_ordinal = i;
    const auto rrf = RetrievalFusion::rrf(rows, configs, 60, 64, rows.size(), 3);
    const auto linear = RetrievalFusion::linear(rows, configs, 64, rows.size(), 3);
    for (size_t i = 0; i < 64; ++i) {
      EXPECT_EQ(rrf.at(i).stable_key, "k" + std::to_string(i));
      EXPECT_EQ(linear.at(i).stable_key, rrf[i].stable_key);
      EXPECT_NEAR(rrf[i].fused_score, 3. / (61. + i), 1e-15);
      EXPECT_NEAR(linear[i].fused_score, (63. - i) / 63., 1e-15);
      EXPECT_EQ(rows.at(rrf[i].representative_ordinal).source_id, "image");
      EXPECT_EQ(rows.at(linear[i].representative_ordinal).source_id, "image");
    }
  }
}

TEST(RetrievalFusionTest, AlreadyRankedAndLateInversionUseIdenticalCanonicalFusion) {
  const auto sources = twoSources();
  std::vector<Candidate> ranked;
  // Source-rank order is independent of arrival interleaving. Deliberately
  // include equal scores, overlapping keys and a partially absent source.
  for (int i = 0; i < 128; ++i) {
    const auto key = std::to_string(1000 + i);
    ranked.push_back({key, "vector", double(i / 4), ranked.size()});
    if (i % 5 != 0) {
      ranked.push_back({key, "text", -double(i / 4), ranked.size()});
    }
  }
  std::vector<Candidate> reordered = ranked;
  // This is a late equal-score stable-key inversion rather than a change in
  // scores: skipping a sort on score alone would change RRF and payload ranks.
  std::swap(reordered.at(reordered.size() - 1), reordered.at(reordered.size() - 3));
  for (const bool linear : {false, true}) {
    for (const size_t limit : {size_t{32}, size_t{128}}) {
      const auto run = [&](const std::vector<Candidate>& input) {
        return linear ? RetrievalFusion::linear(input, sources, limit, input.size(), 2)
                      : RetrievalFusion::rrf(input, sources, 60, limit, input.size(), 2);
      };
      const auto expected = run(ranked);
      const auto actual = run(reordered);
      ASSERT_EQ(actual.size(), expected.size());
      ASSERT_EQ(expected.size(), limit);
      for (size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(actual[i].stable_key, expected[i].stable_key);
        EXPECT_DOUBLE_EQ(actual[i].fused_score, expected[i].fused_score);
        EXPECT_EQ(actual[i].representative_ordinal, expected[i].representative_ordinal);
      }
    }
  }
}

TEST(RetrievalFusionTest, ScratchAllocationsDrainOnSuccessCancellationAndBudgetFailure) {
  std::vector<Candidate> rows;
  const auto sources = twoSources();
  for (size_t i = 0; i < 2048; ++i) {
    rows.push_back({std::to_string(i), sources[i % 2].source_id, double(i % 31), i});
  }
  for (const bool linear : {false, true}) {
    auto run = [&](resource::OwnerMemoryResource& owner, const std::function<void()>& checkpoint) {
      return linear
          ? RetrievalFusion::linear(rows, sources, 100, rows.size(), 2, owner, checkpoint)
          : RetrievalFusion::rrf(rows, sources, 60, 100, rows.size(), 2, owner, checkpoint);
    };
    velox::ArtifactInputMemory memory(resource::standaloneHeapResource(), 2 * 1024 * 1024);
    size_t checkpoints = 0;
    ASSERT_EQ(run(memory, [&] { ++checkpoints; }).size(), 100);
    EXPECT_GT(memory.peakBytes(), rows.size() * sizeof(size_t));
    EXPECT_EQ(memory.liveBytes(), 0);
    ASSERT_GT(checkpoints, 8);
    struct Cancelled {};
    for (const auto stop : {size_t{1}, checkpoints / 2, checkpoints}) {
      size_t observed = 0;
      EXPECT_THROW(run(memory, [&] {
        if (++observed == stop) throw Cancelled{};
      }), Cancelled);
      EXPECT_EQ(observed, stop);
      EXPECT_EQ(memory.liveBytes(), 0);
    }
    velox::ArtifactInputMemory tiny(resource::standaloneHeapResource(), 2048);
    EXPECT_THROW(run(tiny, {}), std::runtime_error);
    EXPECT_GT(tiny.peakBytes(), 0);
    EXPECT_EQ(tiny.liveBytes(), 0);
  }
}

TEST(RetrievalFusionTest, PooledRankingChargesLongKeysAndReturnsOnlyTheWinningPositions) {
  velox::ArtifactInputMemory memory(resource::standaloneHeapResource(), 1 << 20);
  const std::vector<SourceConfig> sources{{"text", ScoreDirection::kHigherIsBetter}};
  const std::string prefix(4096, 'x');
  {
    resource::OwnerVector<PooledCandidate> rows(&memory);
    const auto add = [&](const char suffix, double score) {
      CandidateString key(prefix.data(), prefix.size(), &memory);
      key.push_back(suffix);
      rows.push_back({std::move(key), CandidateString("text", &memory), score});
    };
    add('z', 2);
    add('a', 2);
    add('b', 0);
    const auto retained = memory.liveBytes();
    ASSERT_GE(retained, 3 * prefix.size() + rows.capacity() * sizeof(PooledCandidate));
    for (const auto k : {std::optional<uint64_t>(60), std::optional<uint64_t>()}) {
      const auto result = RetrievalFusion::rank(rows, sources, {k, 2, rows.size(), 1}, memory, {});
      ASSERT_EQ(result.size(), 2);
      EXPECT_EQ(result[0].candidate_index, 1);
      EXPECT_EQ(result[1].candidate_index, 0);
      EXPECT_EQ(memory.liveBytes() - retained, result.capacity() * sizeof(RankedRow));
    }
    EXPECT_EQ(memory.liveBytes(), retained);
  }
  EXPECT_EQ(memory.liveBytes(), 0);
}

TEST(RetrievalFusionTest, EmbeddedNulCannotAliasAnotherSourceKeyPair) {
  std::string nested_source("a\0b", 3);
  std::string nested_key("b\0c", 3);
  std::vector<Candidate> rows = {{nested_key, "a", 0., 0}, {"c", nested_source, 0., 1}};
  std::vector<SourceConfig> sources = {{"a", ScoreDirection::kHigherIsBetter},
                                       {nested_source, ScoreDirection::kHigherIsBetter}};
  EXPECT_EQ(RetrievalFusion::rrf(rows, sources, 60, 2, 2, 2).size(), 2);
}

TEST(RetrievalFusionTest, RrfFusesAcrossSourcesDeterministically) {
  std::vector<Candidate> candidates = {
      {"a", "vector", 0.1, 0},
      {"b", "vector", 0.2, 1},
      {"b", "text", 12.0, 2},
      {"c", "text", 11.0, 3}};

  auto result = RetrievalFusion::rrf(
      candidates, twoSources(), 60, 2, kMaxRows, kMaxFanIn);

  ASSERT_EQ(result.size(), 2);
  EXPECT_EQ(result[0].stable_key, "b");
  EXPECT_EQ(result[0].representative_ordinal, 2);
  EXPECT_GT(result[0].fused_score, result[1].fused_score);
  EXPECT_EQ(result[1].stable_key, "a");
}

TEST(RetrievalFusionTest, RrfDerivesGlobalRanksFromRawScores) {
  std::vector<Candidate> candidates = {
      {"weak", "vector", 0.9, 0},
      {"shared", "text", 100.0, 1},
      {"shared", "vector", 0.1, 2},
      {"weak-text", "text", 1.0, 3}};

  auto result = RetrievalFusion::rrf(
      candidates, twoSources(), 60, 3, kMaxRows, kMaxFanIn);

  ASSERT_EQ(result.size(), 3);
  EXPECT_EQ(result[0].stable_key, "shared");
  EXPECT_EQ(result[0].representative_ordinal, 1);
  EXPECT_NEAR(result[0].fused_score, 2.0 / 61.0, 1e-12);
  EXPECT_EQ(result[1].stable_key, "weak");
  EXPECT_EQ(result[2].stable_key, "weak-text");
}

TEST(RetrievalFusionTest, LinearNormalizesOppositeScoreDirectionsGlobally) {
  std::vector<Candidate> candidates = {
      {"a", "vector", 0.1, 0},
      {"b", "vector", 0.9, 1},
      {"a", "text", 0.0, 2},
      {"b", "text", 100.0, 3}};

  auto result = RetrievalFusion::linear(
      candidates, twoSources(), 2, kMaxRows, kMaxFanIn);

  ASSERT_EQ(result.size(), 2);
  EXPECT_EQ(result[0].stable_key, "a");
  EXPECT_EQ(result[1].stable_key, "b");
  EXPECT_DOUBLE_EQ(result[0].fused_score, 0.5);
  EXPECT_DOUBLE_EQ(result[1].fused_score, 0.5);
}

TEST(RetrievalFusionTest, TieBreakUsesStableKeyAndTopKIsBounded) {
  std::vector<Candidate> candidates = {
      {"z", "vector", 1.0, 0},
      {"a", "vector", 1.0, 1},
      {"m", "vector", 1.0, 2}};
  std::vector<SourceConfig> source = {
      {"vector", ScoreDirection::kLowerIsBetter, 1.0}};

  auto result = RetrievalFusion::linear(
      candidates, source, 2, kMaxRows, kMaxFanIn);

  ASSERT_EQ(result.size(), 2);
  EXPECT_EQ(result[0].stable_key, "a");
  EXPECT_EQ(result[1].stable_key, "m");
}

TEST(RetrievalFusionTest, BoundedSelectionMatchesFullRankingOfLongBinaryKeys) {
  const std::vector<SourceConfig> sources = {
      {"vector", ScoreDirection::kLowerIsBetter, .25},
      {"text", ScoreDirection::kHigherIsBetter, .75},
      {"overlap", ScoreDirection::kHigherIsBetter, 1.0},
      {"absent", ScoreDirection::kLowerIsBetter, 0.5}};
  std::vector<Candidate> candidates;
  for (size_t i = 0; i < 180; ++i) {
    std::string key(192, 'x');
    key.append(1, '\0');
    key.append(std::to_string(i));
    for (size_t source = 0; source < 3; ++source) {
      if ((i + source) % 5 == 0) continue;
      // Repeated scores and asymmetric partial overlap exercise ties and
      // representative choice at the precise selection boundary.
      candidates.push_back({key, sources[source].source_id,
                            static_cast<double>((i * (source + 1)) % 17),
                            candidates.size()});
    }
  }
  std::mt19937 rng(2031);
  for (size_t round = 0; round < 4; ++round) {
    std::shuffle(candidates.begin(), candidates.end(), rng);
    for (size_t i = 0; i < candidates.size(); ++i) {
      candidates[i].input_ordinal = i;
    }
    const auto full_rrf = RetrievalFusion::rrf(
        candidates, sources, 60, 180, kMaxRows, kMaxFanIn);
    const auto full_linear = RetrievalFusion::linear(
        candidates, sources, 180, kMaxRows, kMaxFanIn);
    expectLinearOracle(candidates, sources, full_linear);
    ASSERT_EQ(full_rrf.size(), 180);
    ASSERT_EQ(full_linear.size(), 180);
    for (const size_t limit : {1U, 7U, 179U, 180U, 181U}) {
      const auto rrf = RetrievalFusion::rrf(
          candidates, sources, 60, limit, kMaxRows, kMaxFanIn);
      const auto linear = RetrievalFusion::linear(
          candidates, sources, limit, kMaxRows, kMaxFanIn);
      const auto check_prefix = [&](const auto& actual, const auto& full) {
        ASSERT_EQ(actual.size(), std::min(limit, full.size()));
        for (size_t i = 0; i < actual.size(); ++i) {
          EXPECT_EQ(actual[i].stable_key, full[i].stable_key);
          EXPECT_EQ(actual[i].fused_score, full[i].fused_score);
          EXPECT_EQ(actual[i].representative_ordinal,
                    full[i].representative_ordinal);
        }
      };
      check_prefix(rrf, full_rrf);
      check_prefix(linear, full_linear);
    }
  }
}

TEST(RetrievalFusionTest, SmallTopKDoesNotReserveTheFullDistinctKeyPointerArray) {
  const std::vector<SourceConfig> sources{{"vector", ScoreDirection::kHigherIsBetter}};
  std::vector<Candidate> rows;
  constexpr size_t count = 4096;
  for (size_t i = 0; i < count; ++i) {
    rows.push_back({"key" + std::to_string(i), "vector", double(i % 29), i});
  }
  for (bool linear : {false, true}) {
    const auto run = [&](size_t k, resource::OwnerMemoryResource& memory) {
      return linear ? RetrievalFusion::linear(rows, sources, k, count, 1, memory)
                    : RetrievalFusion::rrf(rows, sources, 60, k, count, 1, memory);
    };
    velox::ArtifactInputMemory full(resource::standaloneHeapResource(), 4 * 1024 * 1024);
    const auto oracle = run(count, full);
    ASSERT_EQ(oracle.size(), count);
    ASSERT_EQ(full.liveBytes(), 0);
    // Allow all real aggregation costs, but not a distinct-key-sized
    // selection array on top of them. Derive the grant from this same runtime
    // so allocator node sizes are not hard-coded for one standard library.
    const auto savings = count * sizeof(RankedRow) + count / 2 * sizeof(void*);
    ASSERT_GT(full.peakBytes(), savings);
    velox::ArtifactInputMemory bounded(resource::standaloneHeapResource(), full.peakBytes() - savings);
    const auto best = run(7, bounded);
    ASSERT_EQ(best.size(), 7);
    EXPECT_EQ(bounded.liveBytes(), 0);
    for (size_t i = 0; i < best.size(); ++i) {
      EXPECT_EQ(best[i].stable_key, oracle[i].stable_key);
      EXPECT_EQ(best[i].fused_score, oracle[i].fused_score);
      EXPECT_EQ(best[i].representative_ordinal, oracle[i].representative_ordinal);
    }
  }
}

TEST(RetrievalFusionTest, ReturnedKeysOutliveInputCandidateStorage) {
  std::string best(256, 'a');
  best.append("\0tail", 5);
  const std::string second(256, 'b');
  std::vector<FusedCandidate> rrf;
  std::vector<FusedCandidate> linear;
  {
    std::vector<Candidate> candidates = {
        {second, "vector", 2.0, 0}, {best, "vector", 1.0, 1}};
    rrf = RetrievalFusion::rrf(candidates, twoSources(), 60, 1,
                               kMaxRows, kMaxFanIn);
    linear = RetrievalFusion::linear(candidates, twoSources(), 1,
                                     kMaxRows, kMaxFanIn);
    for (auto& row : candidates) {
      std::fill(row.stable_key.begin(), row.stable_key.end(), 'z');
    }
  }
  ASSERT_EQ(rrf.size(), 1);
  ASSERT_EQ(linear.size(), 1);
  EXPECT_EQ(rrf.front().stable_key, best);
  EXPECT_EQ(linear.front().stable_key, best);
  EXPECT_EQ(rrf.front().representative_ordinal, 1);
  EXPECT_EQ(linear.front().representative_ordinal, 1);
}

TEST(RetrievalFusionTest, RejectsDuplicateKeyWithinSource) {
  std::vector<Candidate> candidates = {
      {"a", "vector", 0.1, 0},
      {"a", "vector", 0.2, 1}};

  EXPECT_THROW(
      RetrievalFusion::rrf(
          candidates, twoSources(), 60, 10, kMaxRows, kMaxFanIn),
      std::invalid_argument);
}

TEST(RetrievalFusionTest, DuplicateValidationSpansNonadjacentRanksAndEverySource) {
  std::vector<SourceConfig> sources;
  std::vector<Candidate> candidates;
  // The component's caller-supplied fan-in is not restricted to a machine
  // word. A source ordinal is a structural identity, not a bit shift.
  for (size_t source = 0; source < 80; ++source) {
    const auto name = "source-" + std::to_string(source);
    sources.push_back({name, ScoreDirection::kHigherIsBetter, 1.0});
    candidates.push_back({"shared", name, 10.0, candidates.size()});
    candidates.push_back({"other-" + name, name, 5.0, candidates.size()});
  }
  ASSERT_EQ(RetrievalFusion::rrf(candidates, sources, 60, 100,
      candidates.size(), sources.size()).size(), 81);
  ASSERT_EQ(RetrievalFusion::linear(candidates, sources, 100,
      candidates.size(), sources.size()).size(), 81);

  // Each selected source can repeat a key after other ranks and other sources
  // have been interleaved in the input; neither merge may emit partial output.
  for (const auto& source : sources) {
    auto duplicate = candidates;
    duplicate.push_back({"shared", source.source_id, -10.0, duplicate.size()});
    EXPECT_THROW(RetrievalFusion::rrf(duplicate, sources, 60, 1,
        duplicate.size(), sources.size()), std::invalid_argument);
    EXPECT_THROW(RetrievalFusion::linear(duplicate, sources, 1,
        duplicate.size(), sources.size()), std::invalid_argument);
  }
}

TEST(RetrievalFusionTest, RejectsUnknownSourceAndNonFiniteScore) {
  EXPECT_THROW(
      RetrievalFusion::rrf(
          {{"a", "unknown", 1.0, 0}}, twoSources(),
          60, 10, kMaxRows, kMaxFanIn),
      std::invalid_argument);
  EXPECT_THROW(
      RetrievalFusion::rrf(
          {{"a", "vector", std::numeric_limits<double>::quiet_NaN(), 0}},
          twoSources(), 60, 10, kMaxRows, kMaxFanIn),
      std::invalid_argument);
}

TEST(RetrievalFusionTest, EnforcesCandidateAndFanInLimits) {
  std::vector<Candidate> candidates = {{"a", "vector", 1.0, 0}};

  EXPECT_THROW(
      RetrievalFusion::rrf(candidates, twoSources(), 60, 1, 0, kMaxFanIn),
      std::invalid_argument);
  EXPECT_THROW(
      RetrievalFusion::rrf(candidates, twoSources(), 60, 1, kMaxRows, 1),
      std::invalid_argument);
}

TEST(RetrievalFusionTest, LinearFiniteExtremeRangesMatchHighPrecisionOracle) {
  const double max = std::numeric_limits<double>::max();
  for (const auto direction : {ScoreDirection::kHigherIsBetter,
                               ScoreDirection::kLowerIsBetter}) {
    for (const auto& bounds : std::vector<std::pair<double, double>>{
             {-1e308, 1e308}, {-max, max}, {-max / 4.0, max},
             {-max, max / 4.0}, {-1e307, 1e308}}) {
      SCOPED_TRACE(bounds.first);
      SCOPED_TRACE(bounds.second);
      std::vector<Candidate> candidates = {
          {"low", "score", bounds.first, 0},
          {"zero", "score", 0.0, 1},
          {"high", "score", bounds.second, 2}};
      std::vector<SourceConfig> sources = {{"score", direction, 1.0}};

      const auto result = RetrievalFusion::linear(
          candidates, sources, 3, kMaxRows, kMaxFanIn);

      expectLinearOracle(candidates, sources, result);
      ASSERT_EQ(result.size(), 3);
      EXPECT_EQ(result.front().stable_key,
                direction == ScoreDirection::kHigherIsBetter ? "high" : "low");
      EXPECT_DOUBLE_EQ(result.front().fused_score, 1.0);
      EXPECT_DOUBLE_EQ(result.back().fused_score, 0.0);
    }
  }
}

TEST(RetrievalFusionTest, LinearPreservesAdjacentHugeAndSubnormalRanges) {
  const double max = std::numeric_limits<double>::max();
  const double tiny = std::numeric_limits<double>::denorm_min();
  for (const auto& candidates : std::vector<std::vector<Candidate>>{
           {{"low", "score", std::nextafter(max, 0.0), 0},
            {"high", "score", max, 1}},
           {{"low", "score", -tiny, 0}, {"zero", "score", 0.0, 1},
            {"high", "score", tiny, 2}}}) {
    for (const auto direction : {ScoreDirection::kHigherIsBetter,
                                 ScoreDirection::kLowerIsBetter}) {
      std::vector<SourceConfig> sources = {{"score", direction, 1.0}};

      const auto result = RetrievalFusion::linear(
          candidates, sources, candidates.size(), kMaxRows, kMaxFanIn);

      expectLinearOracle(candidates, sources, result);
      ASSERT_EQ(result.size(), candidates.size());
      EXPECT_DOUBLE_EQ(result.front().fused_score, 1.0);
      EXPECT_DOUBLE_EQ(result.back().fused_score, 0.0);
    }
  }
}

TEST(RetrievalFusionTest, LinearEqualExtremeScoresRetainUnitNormalization) {
  const double max = std::numeric_limits<double>::max();
  for (const double score : {-max, 0.0, max}) {
    std::vector<Candidate> candidates = {
        {"a", "vector", score, 0}, {"b", "vector", score, 1},
        {"a", "text", score, 2}, {"b", "text", score, 3}};
    std::vector<SourceConfig> sources = {
        {"vector", ScoreDirection::kLowerIsBetter, 3.0},
        {"text", ScoreDirection::kHigherIsBetter, 7.0}};

    const auto result = RetrievalFusion::linear(
        candidates, sources, 2, kMaxRows, kMaxFanIn);

    expectLinearOracle(candidates, sources, result);
    ASSERT_EQ(result.size(), 2);
    EXPECT_EQ(result[0].stable_key, "a");
    EXPECT_EQ(result[1].stable_key, "b");
    EXPECT_DOUBLE_EQ(result[0].fused_score, 1.0);
    EXPECT_DOUBLE_EQ(result[1].fused_score, 1.0);
  }
}

TEST(RetrievalFusionTest, LinearMissingSourceRetainsConfiguredWeightShare) {
  std::vector<Candidate> candidates = {
      {"best", "text", 9.0, 0}, {"worst", "text", -3.0, 1}};
  std::vector<SourceConfig> sources = {
      {"text", ScoreDirection::kHigherIsBetter, 1.0},
      {"absent", ScoreDirection::kLowerIsBetter, 3.0}};

  const auto result = RetrievalFusion::linear(
      candidates, sources, 2, kMaxRows, kMaxFanIn);

  expectLinearOracle(candidates, sources, result);
  ASSERT_EQ(result.size(), 2);
  EXPECT_EQ(result[0].stable_key, "best");
  EXPECT_DOUBLE_EQ(result[0].fused_score, 0.25);
  EXPECT_DOUBLE_EQ(result[1].fused_score, 0.0);
}

TEST(RetrievalFusionTest, LinearFiniteWeightsUseOverflowSafeRelativeShares) {
  const double max = std::numeric_limits<double>::max();
  const double tiny = std::numeric_limits<double>::denorm_min();
  std::vector<Candidate> candidates = {
      {"a", "vector", -1e308, 0}, {"b", "vector", 1e308, 1},
      {"a", "text", 2.0, 2}, {"b", "text", 8.0, 3}};
  for (const auto& weights : std::vector<std::pair<double, double>>{
           {max, max}, {max, max / 2.0}, {tiny, tiny}, {tiny, 2.0 * tiny},
           {std::numeric_limits<double>::min(), tiny}, {max, tiny}}) {
    SCOPED_TRACE(weights.first);
    SCOPED_TRACE(weights.second);
    std::vector<SourceConfig> sources = {
        {"vector", ScoreDirection::kLowerIsBetter, weights.first},
        {"text", ScoreDirection::kHigherIsBetter, weights.second}};

    const auto result = RetrievalFusion::linear(
        candidates, sources, 2, kMaxRows, kMaxFanIn);

    expectLinearOracle(candidates, sources, result);
  }
}

TEST(RetrievalFusionTest, LinearNormalScoresAcrossThreeSourcesMatchOracle) {
  std::vector<Candidate> candidates = {
      {"a", "distance", 2.0, 0}, {"b", "distance", 6.0, 1},
      {"c", "distance", 8.0, 2}, {"a", "text", -5.0, 3},
      {"b", "text", 2.0, 4}, {"d", "text", 9.0, 5},
      {"b", "other", 0.5, 6}, {"c", "other", 0.5, 7}};
  std::vector<SourceConfig> sources = {
      {"distance", ScoreDirection::kLowerIsBetter, 0.7},
      {"text", ScoreDirection::kHigherIsBetter, 1.3},
      {"other", ScoreDirection::kHigherIsBetter, 3.1},
      {"absent", ScoreDirection::kHigherIsBetter, 0.2}};

  const auto result = RetrievalFusion::linear(
      candidates, sources, 4, kMaxRows, kMaxFanIn);

  expectLinearOracle(candidates, sources, result);
  ASSERT_EQ(result.size(), 4);
  EXPECT_EQ(result.front().stable_key, "b");
}

TEST(RetrievalFusionTest, LinearEmptySourcesReturnEmptyWithExtremeWeights) {
  const double max = std::numeric_limits<double>::max();
  std::vector<SourceConfig> sources = {
      {"vector", ScoreDirection::kLowerIsBetter, max},
      {"text", ScoreDirection::kHigherIsBetter, max}};

  EXPECT_TRUE(RetrievalFusion::linear(
      {}, sources, 2, kMaxRows, kMaxFanIn).empty());
}

TEST(RetrievalFusionTest, LinearRejectsInvalidWeightsAndNonFiniteScores) {
  for (const double weight : {0.0, -1.0,
                              std::numeric_limits<double>::infinity(),
                              std::numeric_limits<double>::quiet_NaN()}) {
    std::vector<SourceConfig> sources = {
        {"score", ScoreDirection::kHigherIsBetter, weight}};
    EXPECT_THROW(
        RetrievalFusion::linear(
            {{"a", "score", 1.0, 0}}, sources, 1, kMaxRows, kMaxFanIn),
        std::invalid_argument);
  }
  for (const double score : {std::numeric_limits<double>::infinity(),
                             -std::numeric_limits<double>::infinity(),
                             std::numeric_limits<double>::quiet_NaN()}) {
    EXPECT_THROW(
        RetrievalFusion::linear(
            {{"a", "vector", score, 0}}, twoSources(), 1, kMaxRows, kMaxFanIn),
        std::invalid_argument);
  }
}

}  // namespace
}  // namespace pangrova::retrieval::test
