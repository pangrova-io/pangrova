#pragma once

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <unordered_map>
#include <utility>
#include <vector>

namespace pangrova::split {

// Construct once per physical object. Splits and readers share the immutable row domain.
struct RetrievalCandidateRows {
  using Scores = std::unordered_map<uint64_t, double>;
  explicit RetrievalCandidateRows(std::vector<uint64_t> rows, std::optional<Scores> exactScores = std::nullopt)
      : positions(std::move(rows)), scores(std::move(exactScores)) {
    std::sort(positions.begin(), positions.end());
    if (std::adjacent_find(positions.begin(), positions.end()) != positions.end()) {
      throw std::runtime_error("Artifact retrieval row-position allowlist contains duplicates");
    }
    if (scores) {
      if (scores->size() != positions.size()) throw std::runtime_error("Missing retrieval scores");
      for (auto row : positions) {
        auto found = scores->find(row);
        if (found == scores->end() || !std::isfinite(found->second)) {
          throw std::runtime_error("Missing or non-finite retrieval score");
        }
      }
    }
  }
  bool contains(uint64_t row) const { return std::binary_search(positions.begin(), positions.end(), row); }
  std::vector<uint64_t> positions;
  std::optional<Scores> scores;
};

}  // namespace pangrova::split
