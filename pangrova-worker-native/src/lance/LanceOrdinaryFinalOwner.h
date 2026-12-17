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
    reads->begin(original_->task_, originalPlan);
    final_reads_ = std::move(reads);
    if (role_ == Role::Producer) {
      provider_reads_ = std::make_unique<LanceFinalProviderReads>(original_->budget_, kOrdinaryMembers);
    }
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
    finalReads().freezeFinal(original_->task_, intent.fingerprint, intent.transaction, intent.timestamp_nanos);
  }

  Output frozenOutput(size_t index) const override {
    requireRole(Role::Producer);
    auto result = finalReads().frozenOutput(original_->task_, index);
    if (!result.path_len || result.path_len > sizeof(result.path) || !result.bytes) {
      throw std::runtime_error("Invalid original Lance final metadata output");
    }
    return {{std::string(reinterpret_cast<const char*>(result.path), result.path_len), result.bytes},
        digest(result.sha256)};
  }

  void readFrozen(size_t index, uint64_t offset, std::span<uint8_t> destination) const override {
    requireRole(Role::Producer);
    finalReads().readFrozen(original_->task_, index, offset, destination);
  }

  void beginExternalRead(uint64_t bytes) override {
    requireRole(Role::Producer);
    if (!provider_reads_) throw std::logic_error("Original provider budget is unavailable");
    const size_t completed = provider_reads_->completed();
    if (completed >= kOrdinaryMembers) throw std::logic_error("Original provider read roster is complete");
    const size_t expectedIndex = kOrdinaryMembers - 1 - completed;
    provider_reads_->begin(frozenOutput(expectedIndex).object.bytes, bytes);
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
        intent.timestamp_nanos, receipts, retainedLimit, generatedCount);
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
  static constexpr size_t kOrdinaryMembers = 2;  // transaction, then manifest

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
};

}  // namespace pangrova::lance
