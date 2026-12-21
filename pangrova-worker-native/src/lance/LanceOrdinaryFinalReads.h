#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "engine/resource/OrdinaryFileProviderSession.h"
#include "engine/resource/OrdinaryMaintenanceFinalization.h"
#include "lance/LanceOriginalReadOwners.h"
#include "lance_c_ffi.h"

namespace pangrova::lance {

// Bound by the original qualified maintenance host. All settled and final
// object reads borrow the same cumulative physical read lease as the source.
// This bridge never allocates provider writes, publishes or infers stage drain.
class LanceOrdinaryFinalReads final {
 public:
  using Accepted = protocol::v2::AcceptedSourceSnapshotRef;
  using FinalObjectReadScope = protocol::v2::ObjectStoreExecutionBinding;
  using Receipt = protocol::v2::LanceReadObjectReceipt;
  using Lease = resource::StorageReadLease;
  using Attempt = std::array<uint8_t, 16>;
  using Digest = std::array<uint8_t, 32>;

  using ObservedMember = resource::OrdinaryMaintenanceFinalization::Member;
  struct Observation {
    LanceCOrdinaryRewriteObservation summary;
    std::vector<ObservedMember> retained;
    std::vector<ObservedMember> generated;
  };

  LanceOrdinaryFinalReads(Accepted original, FinalObjectReadScope storage, std::shared_ptr<Lease> lease,
      uint64_t deadline)
      : original_(std::move(original)), storage_(std::move(storage)), lease_(std::move(lease)), deadline_(deadline) {
    if (!lease_ || deadline_ == 0 || !original_.has_catalog() || original_.tenant_id().empty()
        || storage_.tenant_id() != original_.tenant_id()
        || original_.catalog().SerializeAsString() != storage_.catalog().SerializeAsString()
        || original_.exact_revision_scope_sha256().size() != 32
        || storage_.has_qualified_lance_oss_blob_read() || storage_.has_qualified_lance_oss_blob_write()
        || storage_.has_qualified_lance_oss_selected_read() || storage_.has_qualified_paimon_oss_logical_read()) {
      throw std::invalid_argument("Original Lance final readback requires its admitted maintenance owner");
    }
    const auto& root = original_.dataset_uri();
    provider_ = std::make_shared<const resource::OrdinaryFileProviderSession>(
        storage_, original_.catalog(), root, original_.exact_revision_scope_sha256(), original_.tenant_id(),
        root + "/" + original_.manifest_relative_path());
  }

  void begin(LanceCOrdinaryRewriteTask* task, const Digest& plan, bool indexed) const {
    requireSdk(indexed ? lance_ffi_indexed_btree_begin_readback(task, plan.data())
                      : lance_ffi_ordinary_rewrite_begin_readback(task, plan.data()));
  }

  void reopenStage(LanceCOrdinaryRewriteTask* task, const LanceCOrdinaryRewriteGroup& group,
      const Attempt& attempt, std::span<const std::string> receipts, size_t outputFiles, uint64_t outputBytes) const {
    withOwners(receipts, [&](const auto& wire, auto slots) {
      return lance_ffi_ordinary_rewrite_reopen_stage(task, &group, attempt.data(), wire.data(), slots.data(),
          wire.size(), outputFiles, outputBytes);
    });
  }

  void freezeFinal(LanceCOrdinaryRewriteTask* task, const Digest& intent, const Attempt& transaction,
      uint64_t timestampNanos) const {
    requireSdk(lance_ffi_ordinary_rewrite_prepare_final(task, intent.data(), transaction.data(), timestampNanos));
  }

  LanceCIndexedBTreeFinalInventory freezeIndexed(LanceCOrdinaryRewriteTask* task, const Digest& intent,
      const Attempt& transaction, uint64_t timestampNanos, const std::string& spill,
      size_t outputFiles, uint64_t outputBytes) const {
    requireSdk(lance_ffi_indexed_btree_prepare_final(task, intent.data(), transaction.data(), timestampNanos,
        spill.c_str(), outputFiles, outputBytes));
    LanceCIndexedBTreeFinalInventory inventory{};
    requireSdk(lance_ffi_indexed_btree_final_inventory(task, &inventory));
    return inventory;
  }

  LanceCOrdinaryRewriteOutput frozenOutput(const LanceCOrdinaryRewriteTask* task, size_t index) const {
    LanceCOrdinaryRewriteOutput output{};
    requireSdk(lance_ffi_ordinary_rewrite_final_output(task, index, &output));
    return output;
  }

  void readFrozen(const LanceCOrdinaryRewriteTask* task, size_t index, uint64_t offset,
      std::span<uint8_t> destination) const {
    requireSdk(lance_ffi_ordinary_rewrite_final_read(task, index, offset, destination.data(), destination.size()));
  }

  Observation observeFinal(LanceCOrdinaryRewriteTask* task,
      const Digest& intent, const Attempt& transaction, uint64_t timestampNanos,
      std::span<const std::string> receipts, size_t originalRetainedLimit, size_t originalGeneratedCount,
      bool indexed) const {
    constexpr size_t maxIndexedObservationObjects = 66;
    if ((!indexed && receipts.size() != 2)
        || (indexed && (receipts.size() < 3 || receipts.size() > maxIndexedObservationObjects))) {
      throw std::invalid_argument("Expected the original exact final observation inventory");
    }
    Observation observation{};
    withOwners(receipts, [&](const auto& wire, auto slots) {
      return lance_ffi_ordinary_rewrite_observe_final(task, intent.data(), transaction.data(), timestampNanos,
          wire.data(), slots.data(), wire.size(), &observation.summary);
    });
    // The host derives both bounds from its original receipt roster. Check before allocation.
    if (observation.summary.retained > originalRetainedLimit || !originalGeneratedCount
        || observation.summary.generated != originalGeneratedCount) {
      throw std::runtime_error("Original Lance final observation differs from the settled receipt roster");
    }
    observation.retained = copyMembers(task, false, observation.summary.retained);
    observation.generated = copyMembers(task, true, observation.summary.generated);
    return observation;
  }

 private:
  static void requireSdk(int32_t result) {
    if (result == 0) return;
    const char* cause = lance_ffi_last_error();
    throw std::runtime_error(cause ? cause : "Original Lance final readback failed");
  }

  static std::vector<ObservedMember> copyMembers(const LanceCOrdinaryRewriteTask* task,
      bool generated, size_t count) {
    std::vector<ObservedMember> members;
    members.reserve(count);
    for (size_t index = 0; index < count; ++index) {
      LanceCOrdinaryRewriteMember member{};
      requireSdk(lance_ffi_ordinary_rewrite_observed_member(task, generated ? 1u : 0u, index, &member));
      if (member.path_len == 0 || member.path_len > sizeof(member.path) || member.bytes == 0) {
        throw std::runtime_error("Invalid original Lance final SDK member");
      }
      members.push_back({std::string(reinterpret_cast<const char*>(member.path), member.path_len), member.bytes});
    }
    return members;
  }

  template <typename Operation>
  void withOwners(std::span<const std::string> receipts, Operation&& operation) const {
    constexpr size_t maxWire = 2 * 1024 * 1024;
    if (receipts.size() < 2 || receipts.size() > 256) {
      throw std::invalid_argument("Invalid original settled receipt cohort size");
    }
    size_t remaining = maxWire;
    std::vector<Receipt> decoded(receipts.size());
    std::vector<const Receipt*> members;
    std::vector<LanceCRewriteBytes> wire;
    members.reserve(receipts.size());
    wire.reserve(receipts.size());
    for (size_t i = 0; i < receipts.size(); ++i) {
      const auto& encoded = receipts[i];
      if (encoded.empty() || encoded.size() > remaining || !decoded[i].ParseFromString(encoded)
          || !decoded[i].has_revision()) {
        throw std::invalid_argument("Invalid original settled receipt");
      }
      remaining -= encoded.size();
      members.push_back(&decoded[i]);
      wire.push_back({reinterpret_cast<const uint8_t*>(encoded.data()), encoded.size()});
    }
    const auto& root = original_.dataset_uri();
    LanceOriginalReadOwners owners(original_.catalog(), root, original_.exact_revision_scope_sha256(),
        members, storage_, original_.tenant_id(), lease_, deadline_, Lease::Deadline::max(),
        [provider = provider_, root](const auto& receipt) {
          return provider->openVersion(root + "/" + receipt.relative_path(), receipt.revision());
        });
    requireSdk(std::invoke(std::forward<Operation>(operation), wire, owners.slots()));
  }

  const Accepted original_;
  const FinalObjectReadScope storage_;
  const std::shared_ptr<Lease> lease_;
  const uint64_t deadline_;
  std::shared_ptr<const resource::OrdinaryFileProviderSession> provider_;
};

}  // namespace pangrova::lance
