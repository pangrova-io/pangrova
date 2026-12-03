// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "capabilities/artifact/VectorCandidateRescorer.h"

#include <algorithm>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <limits>
#include <stdexcept>

#include "capabilities/artifact/RowLocatorIndex.h"
#include "vector/ann/BinaryIndexIo.h"

namespace pangrova::artifact {

resource::OwnerVector<vector::ScoredRow> VectorCandidateRescorer::select(
    const std::string& raw_path,
    const std::string& locator_path,
    uint64_t row_count,
    uint64_t raw_bytes,
    std::span<const int64_t> discovered_nodes,
    std::span<const float> query,
    vector::DistanceMetric metric,
    uint64_t limit,
    resource::OwnerMemoryResource& owner,
    const std::function<void()>& checkpoint) {
  if (!checkpoint || query.empty() || query.size() > 65'536 || row_count == 0 ||
      limit == 0 || discovered_nodes.size() > row_count ||
      !vector::validDistanceMetric(static_cast<uint64_t>(metric)) ||
      !std::all_of(query.begin(), query.end(), [](float value) { return std::isfinite(value); })) {
    throw std::invalid_argument("ANN exact rescore input is outside its bound");
  }
  const uint64_t row_bytes = query.size_bytes();
  if (row_count > std::numeric_limits<uint64_t>::max() / row_bytes ||
      row_count * row_bytes != raw_bytes ||
      raw_bytes > static_cast<uint64_t>(std::numeric_limits<std::streamoff>::max()) ||
      std::filesystem::file_size(raw_path) != raw_bytes) {
    throw std::runtime_error("ANN raw vector object has an invalid size");
  }
  checkpoint();
  RowLocatorIndex row_locators(owner);
  row_locators.load(locator_path, row_count, RowLocatorIndex::Lookup::FORWARD_ONLY, checkpoint);
  if (discovered_nodes.empty()) {
    return resource::OwnerVector<vector::ScoredRow>(&owner);
  }

  // The exact rescore order is independent of graph exploration order. Sort
  // only the bounded discovered ordinals, proving uniqueness and accessing
  // each full-precision raw row once in file order.
  resource::OwnerVector<int64_t> nodes(discovered_nodes.begin(), discovered_nodes.end(), &owner);
  size_t comparisons = 0;
  std::sort(nodes.begin(), nodes.end(), [&](int64_t left, int64_t right) {
    if (++comparisons == 4096) {
      checkpoint();
      comparisons = 0;
    }
    return left < right;
  });
  checkpoint();
  if (nodes.front() < 0 || static_cast<uint64_t>(nodes.back()) >= row_count ||
      std::adjacent_find(nodes.begin(), nodes.end()) != nodes.end()) {
    throw std::runtime_error("ANN discovered candidate ordinals are invalid or duplicated");
  }

  std::ifstream input(raw_path, std::ios::binary);
  if (!input) throw std::runtime_error("Cannot open cached ANN raw vectors");
  resource::OwnerVector<float> values(query.size(), &owner);
  vector::AllocatedVectorTopKHeap<resource::OwnerAllocator<vector::ScoredRow>> top(
      static_cast<size_t>(std::min<uint64_t>(limit, nodes.size())), &owner);
  for (int64_t node : nodes) {
    checkpoint();
    const uint64_t offset = static_cast<uint64_t>(node) * row_bytes;
    input.seekg(static_cast<std::streamoff>(offset));
    if (!input || !vector::ann::readLittleEndianArray<float>(input, values) ||
        !std::all_of(values.begin(), values.end(), [](float value) { return std::isfinite(value); })) {
      throw std::runtime_error("ANN full-precision rescore could not read a candidate vector");
    }
    const auto physical_position = row_locators.positionForNode(static_cast<size_t>(node));
    // Physical positions were proved nonnegative, signed and unique by the
    // locator owner. Use them immediately, not the graph insertion ordinal.
    top.push(static_cast<int64_t>(physical_position), vector::metricDistance(
        metric, query.data(), values.data(), query.size()));
  }
  checkpoint();
  return top.drainSorted();
}

}  // namespace pangrova::artifact
