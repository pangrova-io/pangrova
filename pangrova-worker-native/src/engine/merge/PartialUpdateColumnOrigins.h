// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <vector>

#include "engine/merge/MergeCheckpoint.h"

namespace pangrova::merge {

// Each retained, chronologically ordered entry remains alive until the
// caller has copied the final row. Record the origin of each cell, not a
// succession of fully materialized intermediate rows.
template <typename Entry, typename Kind, typename IsNull, typename LatestOnly>
std::optional<std::vector<const Entry*>> partialUpdateColumnOrigins(
    const std::vector<Entry>& versions, size_t columns,
    bool ignoreDelete, bool removeRecordOnDelete, Kind kind,
    IsNull isNull, LatestOnly latestOnly, const MergeCheckpoint& checkpoint = [] {}) {
  std::vector<const Entry*> origins(columns);
  bool initialized = false;
  bool live = false;
  size_t visited = 0;
  for (const auto& version : versions) {
    mergeCheckpointAt(visited++, checkpoint);
    const int8_t valueKind = kind(version);
    if (valueKind == 1 || valueKind == 3) {
      if (!ignoreDelete && !removeRecordOnDelete) {
        throw std::invalid_argument(
            "Partial update rejects retracts without an explicit table delete policy");
      }
      const bool reset = !ignoreDelete && valueKind == 3;
      // In the official Paimon partial-update merge, a key's first
      // retract initializes the value row even when delete is ignored.
      // It does not produce a visible row by itself.
      if (!initialized || reset) {
        std::fill(origins.begin(), origins.end(), &version);
        initialized = true;
      }
      if (reset) live = false;
      continue;
    }

    if (!initialized) {
      std::fill(origins.begin(), origins.end(), &version);
      initialized = true;
    } else {
      for (size_t column = 0; column < columns; ++column) {
        if (latestOnly(column) || !isNull(version, column)) {
          origins[column] = &version;
        }
      }
    }
    live = true;
  }
  checkpoint();
  if (!live) return std::nullopt;
  return origins;
}

}  // namespace pangrova::merge
