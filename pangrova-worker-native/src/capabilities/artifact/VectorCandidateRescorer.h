// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <fstream>
#include <span>
#include <string>

#include "engine/resource/OwnerMemoryResource.h"
#include "vector/VectorDistance.h"
#include "vector/VectorTopKHeap.h"

namespace pangrova::artifact {

class RowLocatorIndex;

// Shared opened raw-vector cursor for filtered and ordinary
// grouped candidate paths. The caller supplies its existing task-owned
// scratch; an adjacent physical run does not reopen or reseek its file.
class ExactVectorReadCursor final {
 public:
  ExactVectorReadCursor(const std::string& path, uint64_t rawBytes, size_t rowElements);
  void read(uint64_t firstNode, std::span<float> rows);
  static double score(std::span<const float> query, std::span<const float> row,
      vector::DistanceMetric metric);

  // Rescore only the supplied discovered ordinals. Reuse task-owned scratch
  // and the opened cursor across batches, reading adjacent candidates as one
  // exact run. Scores and physical row identities are independent of arrival
  // order; the caller owns candidate admission and final ranking.
  void visitCandidates(std::span<int64_t> nodes, const RowLocatorIndex& row_locators,
      std::span<const float> query, vector::DistanceMetric metric,
      resource::OwnerVector<float>& scratch,
      const std::function<void(vector::ScoredRow)>& consume,
      const std::function<void()>& checkpoint);

 private:
  std::ifstream input_;
  const uint64_t raw_bytes_;
  const uint64_t row_bytes_;
  uint64_t next_offset_ = 0;
};

/**
 * Exact rescoring of a discovered candidate set for one immutable source
 * object. Graph ordinals are resolved to canonical physical row positions
 * before ranking. This class does not discover ANN candidates or claim recall
 * outside the supplied set; all scratch and the returned rank use the owner.
 */
class VectorCandidateRescorer final {
 public:
  static resource::OwnerVector<vector::ScoredRow> select(
      const std::string& raw_path,
      const std::string& locator_path,
      uint64_t row_count,
      uint64_t raw_bytes,
      std::span<const int64_t> discovered_nodes,
      std::span<const float> query,
      vector::DistanceMetric metric,
      uint64_t limit,
      resource::OwnerMemoryResource& owner,
      const std::function<void()>& checkpoint);

  // Transfer the already task-owned ANN candidate ordinals without a second
  // allocation, while retaining the same raw and locator layout validation.
  static resource::OwnerVector<vector::ScoredRow> select(
      const std::string& raw_path,
      const std::string& locator_path,
      uint64_t row_count,
      uint64_t raw_bytes,
      resource::OwnerVector<int64_t> discovered_nodes,
      std::span<const float> query,
      vector::DistanceMetric metric,
      uint64_t limit,
      resource::OwnerMemoryResource& owner,
      const std::function<void()>& checkpoint);

  // An execution which already owns the immutable locator index must not
  // reread its sidecar. The discovered ordinals also retain that task owner.
  static resource::OwnerVector<vector::ScoredRow> select(
      const std::string& raw_path,
      const RowLocatorIndex& row_locators,
      uint64_t raw_bytes,
      resource::OwnerVector<int64_t> discovered_nodes,
      std::span<const float> query,
      vector::DistanceMetric metric,
      uint64_t limit,
      resource::OwnerMemoryResource& owner,
      const std::function<void()>& checkpoint);
};

}  // namespace pangrova::artifact
