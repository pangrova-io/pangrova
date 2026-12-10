#include "indexing/retrieval/RetrievalFusion.h"

#include <algorithm>
#include <cmath>
#include <limits>
#include <map>
#include <stdexcept>
#include <string_view>
#include <unordered_map>

namespace pangrova::retrieval {
namespace {

constexpr size_t kUnseenSource = std::numeric_limits<size_t>::max();

struct Aggregate {
  double score{0.0};
  size_t representative_index{0};
  uint64_t representative_rank{std::numeric_limits<uint64_t>::max()};
  size_t last_source{kUnseenSource};
};

struct SourceStats {
  ScoreDirection direction;
  double weight;
  resource::OwnerVector<size_t> ordinals;
  double min_score{std::numeric_limits<double>::infinity()};
  double max_score{-std::numeric_limits<double>::infinity()};
};

// Lexicographic source order fixes floating-point addition and equal-rank payload selection.
using SourceMap = std::map<std::string_view, SourceStats, std::less<>,
    resource::OwnerAllocator<std::pair<const std::string_view, SourceStats>>>;

// The input candidate vector is const and outlives both aggregation and
// selection. The ranking result holds only scores and input positions.
using AggregateMap = resource::OwnerUnorderedMap<std::string_view, Aggregate>;

struct FusionWork {
  resource::OwnerMemoryResource& memory;
  const std::function<void()>& checkpoint;
  size_t steps{0};

  // Sorting can dominate the time spent in the blocking operator. Count
  // comparisons as well as rows, sharing the counter across comparator copies.
  void poll() {
    if ((steps++ % 256) == 0 && checkpoint) checkpoint();
  }
};

template <typename Row>
SourceMap validateInputs(
    std::span<const Row> candidates,
    const std::vector<SourceConfig>& sources,
    size_t output_limit,
    size_t max_candidate_rows,
    size_t max_fan_in,
    FusionWork& work) {
  work.poll();
  if (output_limit == 0) {
    throw std::invalid_argument("retrieval fusion output_limit must be positive");
  }
  if (max_candidate_rows == 0 || candidates.size() > max_candidate_rows) {
    throw std::invalid_argument("retrieval fusion candidate row limit exceeded");
  }
  if (sources.empty() || sources.size() > max_fan_in) {
    throw std::invalid_argument("retrieval fusion source fan-in is invalid");
  }

  SourceMap source_map(&work.memory);
  for (const auto& source : sources) {
    work.poll();
    if (source.source_id.empty() || !std::isfinite(source.weight) ||
        source.weight <= 0.0) {
      throw std::invalid_argument("retrieval fusion source configuration is invalid");
    }
    if (!source_map.emplace(
            source.source_id,
            SourceStats{source.score_direction, source.weight, resource::OwnerVector<size_t>(&work.memory)})
             .second) {
      throw std::invalid_argument(
          "duplicate retrieval source configuration: " + source.source_id);
    }
  }

  for (size_t i = 0; i < candidates.size(); ++i) {
    work.poll();
    const auto& candidate = candidates[i];
    if (candidate.stable_key.empty() || candidate.source_id.empty() ||
        !std::isfinite(candidate.score)) {
      throw std::invalid_argument("retrieval candidate contract violation");
    }
    auto source = source_map.find(candidate.source_id);
    if (source == source_map.end()) {
      throw std::invalid_argument(
          "candidate references undeclared source: " + std::string(candidate.source_id));
    }
    source->second.ordinals.push_back(i);
    source->second.min_score =
        std::min(source->second.min_score, candidate.score);
    source->second.max_score =
        std::max(source->second.max_score, candidate.score);
  }
  for (auto& [id, source] : source_map) {
    const auto better = [&](size_t left, size_t right) {
      work.poll();
      const auto& a = candidates[left];
      const auto& b = candidates[right];
      if (a.score == b.score) return a.stable_key < b.stable_key;
      return source.direction == ScoreDirection::kHigherIsBetter ? a.score > b.score : a.score < b.score;
    };
    // Native top-K sources commonly deliver already-ranked rows. Verify the
    // exact same score and stable-key order (including ties) after grouping
    // interleaved sources before deciding whether a full sort is necessary.
    if (!std::is_sorted(source.ordinals.begin(), source.ordinals.end(), better)) {
      std::sort(source.ordinals.begin(), source.ordinals.end(), better);
    }
  }
  return source_map;
}

template <typename Row, typename Contribution>
AggregateMap accumulate(
    std::span<const Row> candidates,
    const SourceMap& sources,
    FusionWork& work,
    Contribution contribution) {
  AggregateMap aggregates(&work.memory);
  aggregates.reserve(candidates.size());
  size_t source_ordinal = 0;
  for (const auto& [id, source] : sources) {
    uint64_t rank = 0;
    for (size_t index : source.ordinals) {
      work.poll();
      const auto& row = candidates[index];
      auto& aggregate = aggregates[row.stable_key];
      // All rows of one canonical source are processed together. The same
      // aggregate entry detects duplicates even at nonadjacent source ranks,
      // while allowing the same physical key in any distinct retrieval source.
      if (aggregate.last_source == source_ordinal) {
        throw std::invalid_argument(
            "duplicate candidate stable key within retrieval source");
      }
      const bool first = aggregate.last_source == kUnseenSource;
      aggregate.last_source = source_ordinal;
      aggregate.score += contribution(source, row.score, ++rank);
      // At equal rank the first (lexicographically least) source owns the payload,
      // not the first worker batch to arrive.
      if (first || rank < aggregate.representative_rank) {
        aggregate.representative_rank = rank;
        aggregate.representative_index = index;
      }
    }
    ++source_ordinal;
  }
  return aggregates;
}

resource::OwnerVector<RankedRow> finish(
    const AggregateMap& aggregates,
    size_t output_limit,
    FusionWork& work) {
  // All source contributions are final. A loser from any prefix cannot
  // re-enter its top K when more final scores are added. Select in windows
  // bounded by 2*K rather than allocating a second pointer for every key.
  using Entry = AggregateMap::value_type;
  const auto limit = std::min(output_limit, aggregates.size());
  const auto window = limit + std::min(limit, aggregates.size() - limit);
  resource::OwnerVector<const Entry*> ranked(&work.memory);
  ranked.reserve(window);
  const auto better = [&](const Entry* left, const Entry* right) {
    work.poll();
    if (left->second.score != right->second.score) {
      return left->second.score > right->second.score;
    }
    return left->first < right->first;
  };
  const auto retain_best = [&] {
    if (ranked.size() > limit) {
      std::nth_element(ranked.begin(), ranked.begin() + static_cast<ptrdiff_t>(limit),
                       ranked.end(), better);
      ranked.resize(limit);
    }
  };
  for (const auto& entry : aggregates) {
    work.poll();
    if (!std::isfinite(entry.second.score)) {
      throw std::invalid_argument("retrieval fusion produced a non-finite score");
    }
    if (ranked.size() == window) retain_best();
    ranked.push_back(&entry);
  }
  retain_best();
  std::sort(ranked.begin(), ranked.end(), better);

  resource::OwnerVector<RankedRow> result(&work.memory);
  result.reserve(ranked.size());
  for (const auto* entry : ranked) {
    work.poll();
    result.push_back({entry->second.score, entry->second.representative_index});
  }
  return result;
}

double normalizedScore(double score, const SourceStats& source) {
  if (source.max_score == source.min_score) {
    return 1.0;
  }
  double low = source.min_score;
  double high = source.max_score;
  const double half_max = std::numeric_limits<double>::max() / 2.0;
  if (low < 0.0 && high > 0.0 && (low < -half_max || high > half_max)) {
    // A common power-of-two scale preserves min/max normalization while
    // bounding every difference by DOUBLE_MAX, even for [-DOUBLE_MAX, +DOUBLE_MAX].
    // Apply it only to huge opposite-sign endpoints: tiny ranges must retain
    // their subnormal differences. No wider long double is required.
    low *= 0.5;
    high *= 0.5;
    score *= 0.5;
  }
  const double range = high - low;
  const double normalized =
      source.direction == ScoreDirection::kHigherIsBetter
          ? (score - low) / range
          : (high - score) / range;
  if (!std::isfinite(normalized) || normalized < 0.0 || normalized > 1.0) {
    throw std::invalid_argument("retrieval fusion normalized score is invalid");
  }
  return normalized;
}

template <typename Row>
resource::OwnerVector<RankedRow> rankRows(
    std::span<const Row> candidates,
    const std::vector<SourceConfig>& sources,
    const FusionOptions& options,
    FusionWork& work) {
  auto source_map = validateInputs(candidates, sources, options.output_limit,
      options.max_candidate_rows, options.max_fan_in, work);
  if (options.rrf_k) {
    const auto k = *options.rrf_k;
    if (k == 0) {
      throw std::invalid_argument("RRF k must be positive");
    }

    auto aggregates = accumulate(candidates, source_map, work, [k](const SourceStats&, double, uint64_t rank) {
      return static_cast<double>(1.0L / (static_cast<long double>(k) + static_cast<long double>(rank)));
    });
    return finish(aggregates, options.output_limit, work);
  }
  double max_weight = 0.0;
  for (const auto& [source_id, source] : source_map) {
    work.poll();
    (void)source_id;
    max_weight = std::max(max_weight, source.weight);
  }
  // Each configured weight is positive and finite. Scaling by the maximum
  // preserves their relative shares without overflowing or losing an entire
  // subnormal total. Absent sources still participate in the denominator.
  double total_scaled_weight = 0.0;
  for (const auto& [source_id, source] : source_map) {
    work.poll();
    (void)source_id;
    total_scaled_weight += source.weight / max_weight;
  }
  if (!std::isfinite(total_scaled_weight) || total_scaled_weight <= 0.0) {
    throw std::invalid_argument("retrieval fusion weights are invalid");
  }

  auto aggregates = accumulate(candidates, source_map, work, [&](const SourceStats& source, double value, uint64_t) {
    return ((source.weight / max_weight) / total_scaled_weight) * normalizedScore(value, source);
  });
  return finish(aggregates, options.output_limit, work);
}

std::vector<FusedCandidate> materialize(std::span<const Candidate> candidates,
    const std::vector<SourceConfig>& sources, const FusionOptions& options,
    resource::OwnerMemoryResource& memory, const std::function<void()>& checkpoint) {
  FusionWork work{memory, checkpoint};
  const auto ranked = rankRows(candidates, sources, options, work);
  std::vector<FusedCandidate> result;
  result.reserve(ranked.size());
  for (const auto& row : ranked) {
    work.poll();
    const auto& input = candidates[row.candidate_index];
    result.push_back({input.stable_key, row.score, input.input_ordinal});
  }
  return result;
}

}  // namespace

resource::OwnerVector<RankedRow> RetrievalFusion::rank(std::span<const PooledCandidate> candidates,
    const std::vector<SourceConfig>& sources, const FusionOptions& options,
    resource::OwnerMemoryResource& memory, const std::function<void()>& checkpoint) {
  FusionWork work{memory, checkpoint};
  return rankRows(candidates, sources, options, work);
}

std::vector<FusedCandidate> RetrievalFusion::rrf(const std::vector<Candidate>& candidates,
    const std::vector<SourceConfig>& sources, uint64_t rrf_k, size_t output_limit, size_t max_candidate_rows,
    size_t max_fan_in, resource::OwnerMemoryResource& memory, const std::function<void()>& checkpoint) {
  return materialize(candidates, sources, {rrf_k, output_limit, max_candidate_rows, max_fan_in}, memory, checkpoint);
}

std::vector<FusedCandidate> RetrievalFusion::linear(const std::vector<Candidate>& candidates,
    const std::vector<SourceConfig>& sources, size_t output_limit, size_t max_candidate_rows,
    size_t max_fan_in, resource::OwnerMemoryResource& memory, const std::function<void()>& checkpoint) {
  return materialize(candidates, sources, {std::nullopt, output_limit, max_candidate_rows, max_fan_in},
      memory, checkpoint);
}

}  // namespace pangrova::retrieval
