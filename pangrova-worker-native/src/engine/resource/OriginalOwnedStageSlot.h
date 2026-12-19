// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

namespace pangrova::resource {

// At most one live SDK stage in a Worker runtime. The same lock serializes
// creation, observation, member operations and local retirement. The SDK
// object and its private spill are retained across synchronous commands.
// Stage is the resource implementation; retirement must prove local cleanup.
template <typename Identity, typename Stage, typename Messages>
class OriginalOwnedStageSlot final {
 public:
  void activate() {
    std::lock_guard lock(mutex_);
    if (accepting_ || original_) throw std::logic_error(Messages::alreadyActive);
    retired_.reset();
    accepting_ = true;
  }

  template <typename Create>
  std::string prepare(const Identity& original, Create&& create) {
    std::lock_guard lock(mutex_);
    if (!accepting_ || original_) throw std::logic_error(Messages::notAvailable);
    // Enter before the actual SDK call. An uncertain result must not become
    // permission to create a fresh SDK stage and invent new member names.
    retired_.reset();
    original_.emplace(original);
    stage_ = std::forward<Create>(create)();
    if (!stage_) throw std::runtime_error(Messages::missingResult);
    inventory_ = stage_->describeSealedInventory();
    if (inventory_->empty()) {
      inventory_.reset();
      throw std::runtime_error(Messages::missingInventory);
    }
    return *inventory_;
  }

  std::optional<std::string> observe(const Identity& original) const {
    std::lock_guard lock(mutex_);
    if (!accepting_ || original_ != original || retiring_) return std::nullopt;
    return inventory_;
  }

  template <typename Operation>
  void withStage(const Identity& original, Operation&& operation) {
    std::lock_guard lock(mutex_);
    if (!accepting_ || original_ != original || retiring_ || !stage_ || !inventory_) {
      throw std::logic_error(Messages::missingOwner);
    }
    std::forward<Operation>(operation)(*stage_);
  }

  // False is only absence; it is never evidence of a prior successful retire.
  bool retire(const Identity& original) {
    std::lock_guard lock(mutex_);
    if (!accepting_ || original_ != original) return false;
    if (!stage_) throw std::runtime_error(Messages::unconfirmed);
    retiring_ = true;
    stage_->retire();
    clear();
    return true;
  }

  // The actual original host owns the durable proof. Only the caller-specific
  // verification runs under this same stage lock. Keep the single exact
  // completed local acknowledgement for replay while no next stage exists;
  // a missing owner is never evidence that it previously retired.
  template <typename Verify>
  bool retireWithProof(const Identity& original, const std::string& proof, Verify&& verify) {
    std::lock_guard lock(mutex_);
    if (!accepting_ || proof.empty()) return false;
    if (original_ != original) {
      return retired_ && retired_->original == original && retired_->proof == proof;
    }
    if (!stage_) throw std::runtime_error(Messages::unconfirmed);
    if (!retiring_) std::forward<Verify>(verify)(*stage_);
    else if (!retiring_proof_ || *retiring_proof_ != proof) {
      throw std::logic_error(Messages::missingOwner);
    }
    retiring_proof_.emplace(proof);
    retiring_ = true;
    stage_->retire();
    retired_.emplace(Retired{original, proof});
    clear();
    return true;
  }

  // Local expiry is neither a durable retirement proof nor a runtime shutdown.
  // A failed constructor can leave only the original identity. A lost response
  // can leave no stage at all. Neither case authorizes a second prepare.
  void discardExpired(const Identity& original) {
    std::lock_guard lock(mutex_);
    if (original_ && original_ != original) throw std::logic_error(Messages::missingOwner);
    if (stage_) {
      retiring_ = true;
      stage_->retire();
    }
    clear();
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
    retired_.reset();
  }

 private:
  struct Retired {
    Identity original;
    std::string proof;
  };

  void clear() {
    stage_.reset();
    inventory_.reset();
    original_.reset();
    retiring_proof_.reset();
    retiring_ = false;
  }

  mutable std::mutex mutex_;
  bool accepting_ = false;
  bool retiring_ = false;
  std::optional<Identity> original_;
  std::optional<std::string> inventory_;
  std::optional<std::string> retiring_proof_;
  std::optional<Retired> retired_;
  std::unique_ptr<Stage> stage_;
};

}  // namespace pangrova::resource
