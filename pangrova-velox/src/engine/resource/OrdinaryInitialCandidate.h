#pragma once

#include <cstdint>
#include <span>
#include <string>
#include <vector>

namespace pangrova::resource {

// Metadata-only independent SDK candidate from the original already admitted
// publication. The actual Java/Native owner remains responsible for transport,
// resource grants and subsequent storage receipts; this never publishes.
struct OrdinaryInitialInput {
  std::vector<std::string> data;
  std::string transaction;
  std::string attempt;
  uint64_t rows;
};
struct OrdinaryInitialCandidate {
  std::string transaction;
  std::string manifest;
  uint64_t rows;
  std::string observedStageProjection;
  std::vector<std::string> removedDataPaths;
};

OrdinaryInitialCandidate prepareOrdinaryInitialCandidate(const std::string& originalRequest,
    const std::string& localStorage, std::span<const OrdinaryInitialInput> originalInputs,
    uint64_t timestampMs, uint64_t expectedTotalRows);

}  // namespace pangrova::resource
