// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include "lance/LanceBlobStageSlot.h"
#include "lance/LanceBlobStageTransfer.h"

namespace pangrova::lance {

// Process-local owner of one admitted original stage. No pointer, path,
// credential or local lease identity is returned on the wire.
class LanceBlobStageOwner final {
 public:
  static LanceBlobStageOwner& instance();
  void activate();
  void drain();

  // Only an already-issued original invocation may enter this operation.
  // Recovery observes its live stage; it does not repeat preparation.
  std::string prepare(const LanceBlobStageInvocation& original,
      const protocol::v2::LanceBlobStageInputRequest& request,
      const protocol::v2::CatalogExecutionBinding& catalog, const std::string& tenant,
      const google::protobuf::RepeatedPtrField<protocol::v2::ObjectStoreExecutionBinding>& workerStorage,
      const LanceCBlobStageOptions& localGrant, std::shared_ptr<arrow::MemoryPool> pool,
      std::shared_ptr<resource::TaskObjectReadBudget> readBudget, std::function<bool()> stopped,
      uint64_t deadlineEpochMs = 0,
      const protocol::v2::LanceBlobExtentSuccessorWitness* successor = nullptr);
  std::optional<std::string> observe(const LanceBlobStageInvocation& original) const;
  void withStage(const LanceBlobStageInvocation& original,
      const std::function<void(LanceBlobStageTransfer&)>& operation);
  std::optional<std::string> finalizeExtent(const LanceBlobStageInvocation& original,
      const protocol::v2::LanceBlobExtentFinalizeInput& input, bool observe);
  bool retire(const LanceBlobStageInvocation& original);

 private:
  LanceBlobStageOwner() = default;
  LanceBlobStageSlot<LanceBlobStageTransfer> slot_;
};

}  // namespace pangrova::lance
