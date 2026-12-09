// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cstdint>
#include <functional>
#include <span>
#include <string>

#include "engine/resource/OwnerMemoryResource.h"
#include "vector/VectorDistance.h"
#include "vector/VectorTopKHeap.h"

namespace pangrova::artifact {

class RowLocatorIndex;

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
