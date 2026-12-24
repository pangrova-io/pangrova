// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

#include "engine/resource/OriginalOwnedStageSlot.h"

namespace pangrova::lance {

// Identity of the already durable V269 invocation. This is not permission to
// start a new invocation. The admitted host still owns the single START.
struct LanceBlobStageInvocation {
  std::string executionId;
  std::string invocationId;
  std::string requestSha256;
  std::string tenant;
  std::string catalogIdentity;
  std::string datasetUri;
  std::string storageScopeSha256;
  uint32_t closureProfile = 0;
  bool operator==(const LanceBlobStageInvocation&) const = default;
};

// Format-specific identity and diagnostics are unchanged; the process-local
// synchronization, original stage ownership and shutdown are shared mechanics.
struct LanceBlobStageMessages {
  static constexpr const char* alreadyActive = "Managed Blob stage runtime is already active";
  static constexpr const char* notAvailable = "Managed Blob stage slot is not available";
  static constexpr const char* missingResult = "Managed Blob original stage result is absent";
  static constexpr const char* missingInventory = "Managed Blob original stage inventory is absent";
  static constexpr const char* missingOwner = "Managed Blob stage has no live original owner";
  static constexpr const char* unconfirmed = "Original Blob stage result is unconfirmed";
};
template <typename Stage>
using LanceBlobStageSlot = resource::OriginalOwnedStageSlot<LanceBlobStageInvocation, Stage, LanceBlobStageMessages>;

}  // namespace pangrova::lance
