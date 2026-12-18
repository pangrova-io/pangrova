#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "engine/resource/OrdinaryMaintenancePlanner.h"
#include "lance/LanceOrdinaryMaintenanceReads.h"

namespace pangrova::lance {

// Original metadata-only run owner. Unlike the V249 rewrite stage this has
// no issued task, attempt, spill, output or mutation action. The host supplies
// the original catalog source receipt cohort and its own finite read lease.
class LanceOrdinaryPlanningOwner final : public resource::OrdinaryMaintenancePlanner {
 public:
  using Accepted = protocol::v2::AcceptedSourceSnapshotRef;
  using Receipt = protocol::v2::LanceReadObjectReceipt;
  using Storage = protocol::v2::ObjectStoreExecutionBinding;
  using Budget = resource::TaskObjectReadBudget;
  using Lease = resource::StorageReadLease;

  LanceOrdinaryPlanningOwner(std::string acceptedWire, std::vector<std::string> receiptWire,
      std::string completeDigest, Storage storage, LanceCOrdinaryRewriteProfile profile,
      uint64_t deadline, uint64_t rowBound, uint64_t metadataBytes, uint64_t decodedBytes, uint64_t readBytes,
      std::optional<resource::RecordedBTreePlanningSource> btree)
      : accepted_wire_(std::move(acceptedWire)), receipt_wire_(std::move(receiptWire)),
        storage_(std::move(storage)), profile_(profile), btree_(std::move(btree)), deadline_(deadline),
        row_bound_(rowBound),
        metadata_bytes_(metadataBytes), decoded_bytes_(decodedBytes) {
    require(accepted_.ParseFromString(accepted_wire_) && accepted_.has_catalog() &&
        storage_.catalog().SerializeAsString() == accepted_.catalog().SerializeAsString() &&
        !storage_.tenant_id().empty() && storage_.tenant_id() == accepted_.tenant_id() &&
        receipt_wire_.size() >= 2 && receipt_wire_.size() <= 257 && completeDigest.size() == 32 &&
        deadline_ > 0 && rowBound > 0 && metadataBytes > 0 && decodedBytes > 0 && readBytes > 0);
    std::copy_n(completeDigest.begin(), complete_.size(), complete_.begin());
    if (btree_) require(btree_->field_id >= 0);
    size_t wire = 0;
    receipts_.reserve(receipt_wire_.size());
    for (const auto& value : receipt_wire_) {
      require(!value.empty() && value.size() <= metadata_bytes_ && wire <= metadata_bytes_ - value.size());
      wire += value.size();
      Receipt receipt;
      require(receipt.ParseFromString(value));
      receipts_.push_back(std::move(receipt));
    }
    budget_ = std::make_shared<Budget>(readBytes);
    lease_ = std::make_shared<Lease>(budget_, Lease::Deadline::max(), 1, resource::kExactReadRangeBytes);
    requireActive();
  }

  LanceOrdinaryPlanningOwner(const LanceOrdinaryPlanningOwner&) = delete;
  LanceOrdinaryPlanningOwner& operator=(const LanceOrdinaryPlanningOwner&) = delete;

  // Official SDK opens and plans the exact original complete snapshot only.
  void prepare() override {
    requireActive();
    require(!entered_);
    entered_ = true;
    std::vector<const Receipt*> members;
    members.reserve(receipts_.size());
    for (const auto& receipt : receipts_) members.push_back(&receipt);
    std::vector<LanceCRewriteBytes> wire;
    wire.reserve(receipt_wire_.size());
    for (const auto& value : receipt_wire_) wire.push_back({reinterpret_cast<const uint8_t*>(value.data()), value.size()});
    LanceCRewriteBytes accepted{reinterpret_cast<const uint8_t*>(accepted_wire_.data()), accepted_wire_.size()};
    std::optional<LanceCRecordedBTreeSource> evidence;
    if (btree_) {
      auto& value = evidence.emplace();
      value.roster_version = 1;
      value.roster_count = 1;
      std::copy(btree_->contributor.begin(), btree_->contributor.end(), value.contributor_uuid);
      value.field_id = btree_->field_id;
      std::copy(btree_->membership_sha256.begin(), btree_->membership_sha256.end(), value.membership_sha256);
    }
    task_ = openOrdinaryMaintenanceReads(accepted_, storage_, members, lease_, accepted,
        wire, complete_.data(), profile_, deadline_, row_bound_, metadata_bytes_, decoded_bytes_,
        evidence ? &*evidence : nullptr);
    if (!task_) ffiError();
    requireActive();
  }

  Summary summary() const override {
    requireActive();
    LanceCOrdinaryRewriteSummary value{};
    if (!task_ || lance_ffi_ordinary_rewrite_summary(task_, &value) != 0) ffiError();
    require(value.groups <= 256);
    // The SDK has joined a plan and independently matched the manifested contributor and original versions.
    return {digest(value.plan_sha256), value.groups, btree_};
  }

  Group group(size_t ordinal) const override {
    requireActive();
    LanceCOrdinaryRewriteGroup value{};
    if (!task_ || lance_ffi_ordinary_rewrite_group(task_, ordinal, &value) != 0) ffiError();
    require(value.ordinal == ordinal);
    return {digest(value.plan_sha256), digest(value.sdk_task_sha256), digest(value.input_inventory_sha256),
        value.ordinal, value.input_files, value.input_bytes, value.physical_rows};
  }

  void cancel() const override { lease_->requestTaskCancel(); }

  // Successful close joins the exact original read owners. A failure keeps
  // the same handle for retry; it cannot imply publication or stage drain.
  void close() override {
    cancel();
    if (task_) {
      if (lance_ffi_ordinary_rewrite_close(task_) != 0) ffiError();
      task_ = nullptr;
    }
    lease_->revokeAndDrain();
    budget_->stopAndDrain();
  }

 private:
  friend class LanceOrdinaryFinalOwner;

  static std::array<uint8_t, 32> digest(const uint8_t (&value)[32]) {
    std::array<uint8_t, 32> result{};
    std::copy_n(value, result.size(), result.begin());
    return result;
  }
  static void require(bool valid) {
    if (!valid) throw std::invalid_argument("Invalid original ordinary Lance planning state");
  }
  [[noreturn]] static void ffiError() {
    const char* message = lance_ffi_last_error();
    throw std::runtime_error(message ? message : "Original Lance planning SDK operation failed");
  }
  void requireActive() const {
    const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    if (!budget_ || budget_->stopped() || now < 0 || deadline_ <= static_cast<uint64_t>(now)) {
      throw std::runtime_error("Original Lance planning owner is no longer active");
    }
  }

  std::string accepted_wire_;
  std::vector<std::string> receipt_wire_;
  Storage storage_;
  LanceCOrdinaryRewriteProfile profile_{};
  std::optional<resource::RecordedBTreePlanningSource> btree_;
  uint64_t deadline_, row_bound_, metadata_bytes_, decoded_bytes_;
  Accepted accepted_;
  std::vector<Receipt> receipts_;
  std::array<uint8_t, 32> complete_{};
  std::shared_ptr<Budget> budget_;
  std::shared_ptr<Lease> lease_;
  LanceCOrdinaryRewriteTask* task_ = nullptr;
  bool entered_ = false;
};

}  // namespace pangrova::lance
