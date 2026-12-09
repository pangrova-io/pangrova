// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cstdint>
#include <functional>
#include <span>
#include <string>
#include <vector>

#include "engine/resource/OwnerMemoryResource.h"

namespace pangrova::artifact {

/**
 * Compact, immutable node-ordinal to row-locator sidecar.
 *
 * Schema v1 stores source-object-scoped physical positions. The source object
 * is carried by ArtifactObject, so each entry is one unsigned little-endian
 * 64-bit row position. Readers validate the complete header and exact file
 * length before exposing any locator.
 */
class RowLocatorSidecar final {
 public:
  static constexpr uint32_t kSchemaVersion = 1;
  static constexpr uint32_t kPhysicalRowPositionKind = 1;

  static void writePhysicalRowPositions(
      const std::string& path,
      std::span<const uint64_t> row_positions,
      const std::function<void()>& checkpoint = {});

  static std::vector<uint64_t> readPhysicalRowPositions(
      const std::string& path,
      uint64_t max_entries,
      const std::function<void()>& checkpoint = {});

  // The same on-disk metadata/size checks precede allocation in the actual
  // query task owner. The owner outlives the returned immutable positions.
  static resource::OwnerVector<uint64_t> readOwnedPhysicalRowPositions(
      const std::string& path, uint64_t max_entries,
      resource::OwnerMemoryResource& owner, const std::function<void()>& checkpoint = {});

  // Exact selected-source count, directly into the original caller's admitted
  // array. No temporary payload or per-row stream allocation.
  static void readExactPhysicalRowPositions(
      const std::string& path, std::span<uint64_t> destination,
      const std::function<void()>& checkpoint);
};

}  // namespace pangrova::artifact
