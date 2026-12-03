#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "engine/resource/OwnerMemoryResource.h"

namespace pangrova::retrieval {

enum class ScoreDirection : uint8_t {
  kHigherIsBetter = 1,
  kLowerIsBetter = 2,
};

struct Candidate {
  std::string stable_key;
  std::string source_id;
  double score;
  size_t input_ordinal;
};

using CandidateString = std::basic_string<char, std::char_traits<char>, resource::OwnerAllocator<char>>;

struct PooledCandidate {
  CandidateString stable_key;
  CandidateString source_id;
  double score;
};

struct FusionOptions {
  // Present for reciprocal-rank fusion. Linear fusion uses the configured source weights.
  std::optional<uint64_t> rrf_k;
  size_t output_limit;
  size_t max_candidate_rows;
  size_t max_fan_in;
};

struct RankedRow {
  double score;
  size_t candidate_index;
};

struct SourceConfig {
  std::string source_id;
  ScoreDirection score_direction;
  double weight{1.0};
};

struct FusedCandidate {
  std::string stable_key;
  double fused_score;
  size_t representative_ordinal;
};

/** Bounded, deterministic Native implementations of cross-source fusion. */
class RetrievalFusion final {
 public:
  /** Task path: retain variable-width inputs in the operator pool and return only row indices. */
  static resource::OwnerVector<RankedRow> rank(
      std::span<const PooledCandidate> candidates,
      const std::vector<SourceConfig>& sources,
      const FusionOptions& options,
      resource::OwnerMemoryResource& memory,
      const std::function<void()>& checkpoint);

  static std::vector<FusedCandidate> rrf(
      const std::vector<Candidate>& candidates,
      const std::vector<SourceConfig>& sources,
      uint64_t rrf_k,
      size_t output_limit,
      size_t max_candidate_rows,
      size_t max_fan_in,
      resource::OwnerMemoryResource& memory = resource::standaloneHeapResource(),
      const std::function<void()>& checkpoint = {});

  /** Min/max normalized weighted fusion; finite positive weights may exceed
   * DOUBLE_MAX in aggregate. Returns finite scores or rejects invalid input. */
  static std::vector<FusedCandidate> linear(
      const std::vector<Candidate>& candidates,
      const std::vector<SourceConfig>& sources,
      size_t output_limit,
      size_t max_candidate_rows,
      size_t max_fan_in,
      resource::OwnerMemoryResource& memory = resource::standaloneHeapResource(),
      const std::function<void()>& checkpoint = {});
};

}  // namespace pangrova::retrieval
