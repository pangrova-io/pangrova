// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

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
  bool operator==(const LanceBlobStageInvocation&) const = default;
};

// At most one live SDK stage in a Worker runtime. The same lock serializes
// creation, observation, member operations and local retirement. The SDK
// object and its private spill are retained across synchronous commands.
// Stage is the resource implementation; retirement must prove local cleanup.
template <typename Stage>
class LanceBlobStageSlot final {
 public:
  void activate() {
    std::lock_guard lock(mutex_);
    if (accepting_ || original_) throw std::logic_error("Managed Blob stage runtime is already active");
    accepting_ = true;
  }

  template <typename Create>
  std::string prepare(const LanceBlobStageInvocation& original, Create&& create) {
    std::lock_guard lock(mutex_);
    if (!accepting_ || original_) throw std::logic_error("Managed Blob stage slot is not available");
    // Enter before the actual SDK call. An uncertain result must not become
    // permission to create a fresh SDK stage and invent new member names.
    original_.emplace(original);
    stage_ = std::forward<Create>(create)();
    if (!stage_) throw std::runtime_error("Managed Blob original stage result is absent");
    inventory_ = stage_->describeSealedInventory();
    if (inventory_->empty()) {
      inventory_.reset();
      throw std::runtime_error("Managed Blob original stage inventory is absent");
    }
    return *inventory_;
  }

  std::optional<std::string> observe(const LanceBlobStageInvocation& original) const {
    std::lock_guard lock(mutex_);
    if (!accepting_ || original_ != original || retiring_) return std::nullopt;
    return inventory_;
  }

  template <typename Operation>
  void withStage(const LanceBlobStageInvocation& original, Operation&& operation) {
    std::lock_guard lock(mutex_);
    if (!accepting_ || original_ != original || retiring_ || !stage_ || !inventory_) {
      throw std::logic_error("Managed Blob stage has no live original owner");
    }
    std::forward<Operation>(operation)(*stage_);
  }

  // False is only absence; it is never evidence of a prior successful retire.
  bool retire(const LanceBlobStageInvocation& original) {
    std::lock_guard lock(mutex_);
    if (!accepting_ || original_ != original) return false;
    if (!stage_) throw std::runtime_error("Original Blob stage result is unconfirmed");
    retiring_ = true;
    stage_->retire();
    clear();
    return true;
  }

  // Called by the runtime before its memory and filesystem owners are torn
  // down. A failed explicit retirement remains owned for the next drain;
  // closure of this process is not a durable publication or deletion receipt.
  void drain() {
    std::lock_guard lock(mutex_);
    accepting_ = false;
    if (stage_) {
      retiring_ = true;
      stage_->retire();
    }
    clear();
  }

 private:
  void clear() {
    stage_.reset();
    inventory_.reset();
    original_.reset();
    retiring_ = false;
  }

  mutable std::mutex mutex_;
  bool accepting_ = false;
  bool retiring_ = false;
  std::optional<LanceBlobStageInvocation> original_;
  std::optional<std::string> inventory_;
  std::unique_ptr<Stage> stage_;
};

}  // namespace pangrova::lance
