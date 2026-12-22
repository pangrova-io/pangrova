#pragma once

#include <algorithm>
#include <cstddef>
#include <limits>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>

#include "engine/resource/OrdinaryMaintenanceFinalization.h"
#include "lance/LanceFinalProviderReads.h"
#include "lance/LanceOrdinaryFinalReads.h"
#include "lance/LanceOrdinaryPlanningOwner.h"

namespace pangrova::lance {

// Owns one fresh private finalization SDK session. The format-specific
// observer may not use the stage producer or the handle that froze outputs.
class LanceOrdinaryFinalOwner final : public resource::OrdinaryMaintenanceFinalization {
 public:
  LanceOrdinaryFinalOwner(std::unique_ptr<LanceOrdinaryPlanningOwner> original, Role role)
      : original_(std::move(original)), role_(role) {
    if (!original_) throw std::invalid_argument("Missing original Lance finalization lease");
  }

  void begin(const Digest& originalPlan) override {
    original_->prepare();
    auto reads = std::make_unique<LanceOrdinaryFinalReads>(
        original_->accepted_, original_->storage_, original_->lease_, original_->deadline_);
    reads->begin(original_->task_, originalPlan, original_->btree_.has_value());
    final_reads_ = std::move(reads);
  }

  void reopenSettledStage(const resource::OrdinaryMaintenancePlanner::Group& issued,
      const Attempt& attempt, std::span<const std::string> receipts,
      size_t outputFiles, uint64_t outputBytes) const override {
    const auto& reads = finalReads();
    LanceCOrdinaryRewriteGroup actual{};
    if (issued.ordinal > std::numeric_limits<size_t>::max()) {
      throw std::invalid_argument("Original Lance settled group ordinal exceeds native range");
    }
    const auto reproduce = lance_ffi_ordinary_rewrite_group(
        original_->task_, static_cast<size_t>(issued.ordinal), &actual);
    const auto matches = [](const auto& expected, const auto& native) {
      return std::equal(expected.begin(), expected.end(), native);
    };
    if (reproduce != 0 || issued.ordinal != actual.ordinal || issued.input_files != actual.input_files
        || issued.input_bytes != actual.input_bytes || issued.physical_rows != actual.physical_rows
        || !matches(issued.plan_sha256, actual.plan_sha256)
        || !matches(issued.sdk_task_sha256, actual.sdk_task_sha256)
        || !matches(issued.input_inventory_sha256, actual.input_inventory_sha256)) {
      throw std::invalid_argument("Original Lance settled group cannot be reproduced from the accepted plan");
    }
    reads.reopenStage(original_->task_, actual, attempt, receipts, outputFiles, outputBytes);
  }

  void freeze(const Intent& intent) const override {
    requireRole(Role::Producer);
    if (original_->btree_) throw std::logic_error("Indexed Lance finalization requires its original disk grant");
    finalReads().freezeFinal(original_->task_, intent.fingerprint, intent.transaction, intent.timestamp_nanos);
  }

  IndexedInventory freezeIndexed(const Intent& intent, const std::string& spill,
      size_t outputFiles, uint64_t outputBytes) override {
    requireRole(Role::Producer);
    if (!original_->btree_ || indexed_files_ != 0 || outputFiles == 0 || outputFiles > kMaxIndexFiles) {
      throw std::logic_error("Original indexed finalization is not available");
    }
    const auto inventory = finalReads().freezeIndexed(original_->task_, intent.fingerprint, intent.transaction,
        intent.timestamp_nanos, spill, outputFiles, outputBytes);
    if (inventory.field_id != original_->btree_->field_id || inventory.index_files == 0
        || inventory.index_files > outputFiles) {
      throw std::runtime_error("Official indexed output differs from the original field or file bound");
    }
    Attempt successor{};
    std::copy_n(inventory.successor, successor.size(), successor.begin());
    indexed_files_ = inventory.index_files;
    return {successor, inventory.field_id, indexed_files_};
  }

  Output frozenOutput(size_t index) const override {
    requireRole(Role::Producer);
    requireFrozenIndex(index);
    auto result = finalReads().frozenOutput(original_->task_, index);
    if (!result.path_len || result.path_len > sizeof(result.path) || !result.bytes) {
      throw std::runtime_error("Invalid original Lance final metadata output");
    }
    return {{std::string(reinterpret_cast<const char*>(result.path), result.path_len), result.bytes},
        digest(result.sha256)};
  }

  void readFrozen(size_t index, uint64_t offset, std::span<uint8_t> destination) const override {
    requireRole(Role::Producer);
    requireFrozenIndex(index);
    finalReads().readFrozen(original_->task_, index, offset, destination);
  }

  void bindRecoveredReadExtents(std::span<const uint64_t> extents) override {
    requireRole(Role::Producer);
    if (!original_->btree_ || indexed_files_ != 0 || provider_reads_
        || extents.size() < 3 || extents.size() > kMaxIndexFiles + 2) {
      throw std::logic_error("Indexed recovery differs from its original provider layout");
    }
    provider_reads_ = std::make_unique<LanceFinalProviderReads>(original_->budget_,
        std::vector<uint64_t>(extents.begin(), extents.end()));
  }

  void beginExternalRead(uint64_t bytes) override {
    requireRole(Role::Producer);
    if (!provider_reads_) {
      // The real SDK extents also determine the required provider transfer order.
      std::vector<uint64_t> extents;
      extents.reserve(indexed_files_ + 2);
      for (size_t i = 0; i < indexed_files_; ++i) extents.push_back(frozenOutput(i + 2).object.bytes);
      extents.push_back(frozenOutput(1).object.bytes);
      extents.push_back(frozenOutput(0).object.bytes);
      provider_reads_ = std::make_unique<LanceFinalProviderReads>(original_->budget_, std::move(extents));
    }
    provider_reads_->begin(bytes);
  }

  void finishExternalRead(uint64_t verifiedBytes) override {
    requireRole(Role::Producer);
    if (!provider_reads_) throw std::logic_error("Original provider budget is unavailable");
    provider_reads_->finish(verifiedBytes);
  }

  void abortExternalRead() override {
    if (provider_reads_) provider_reads_->abort();
  }

  Observation observe(const Intent& intent, std::span<const std::string> receipts, size_t retainedLimit,
      size_t generatedCount) const override {
    requireRole(Role::Observer);
    auto observed = finalReads().observeFinal(original_->task_, intent.fingerprint, intent.transaction,
        intent.timestamp_nanos, receipts, retainedLimit, generatedCount, original_->btree_.has_value());
    const auto& actual = observed.summary;
    return {actual.version, actual.rows, digest(actual.source_manifest_sha256), digest(actual.schema_sha256),
        digest(actual.manifest_sha256), digest(actual.transaction_sha256), std::move(observed.retained),
        std::move(observed.generated)};
  }

  void cancel() const override { original_->cancel(); }

  JoinedReads close() override {
    abortExternalRead();
    original_->close();
    final_reads_.reset();
    const auto usage = original_->budget_->snapshot();
    return {usage.requested_bytes, usage.returned_bytes, usage.payload_calls, usage.metadata_calls,
        usage.failed_calls};
  }

 private:
  static constexpr size_t kMaxIndexFiles = 64;

  void requireFrozenIndex(size_t ordinal) const {
    if (ordinal >= 2 + indexed_files_ || (original_->btree_ && indexed_files_ == 0)) {
      throw std::invalid_argument("No such exact frozen Lance output");
    }
  }

  static Digest digest(const uint8_t (&bytes)[32]) {
    Digest output{};
    std::copy_n(bytes, output.size(), output.begin());
    return output;
  }

  void requireRole(Role expected) const {
    if (role_ != expected) throw std::logic_error("Original Lance finalization role differs from its admission");
  }

  const LanceOrdinaryFinalReads& finalReads() const {
    original_->requireActive();
    if (!original_->task_ || !final_reads_) throw std::logic_error("Original Lance final readback has not started");
    return *final_reads_;
  }

  const std::unique_ptr<LanceOrdinaryPlanningOwner> original_;
  const Role role_;
  std::unique_ptr<LanceOrdinaryFinalReads> final_reads_;
  std::unique_ptr<LanceFinalProviderReads> provider_reads_;
  size_t indexed_files_ = 0;
};

}  // namespace pangrova::lance
