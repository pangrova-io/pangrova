#pragma once

#include <algorithm>
#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <span>
#include <stdexcept>
#include <string>
#include <vector>

#include "lance/LanceOriginalReadOwners.h"

namespace pangrova::lance {

// The existing selected read role still validates its exact partition and
// scope before delegating only physical joined callback ownership.
class LanceSelectedReadOwners final {
 public:
  using Lease = LanceOriginalReadOwners::Lease;
  using Factory = LanceOriginalReadOwners::Factory;

  LanceSelectedReadOwners(const protocol::v2::ScanPartitionDetail& partition,
      const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& originalTenant,
      std::shared_ptr<Lease> originalLease, uint64_t originalDeadlineEpochMs, Lease::Deadline until,
      Factory originalFactory) {
    if (partition.has_protected_lance_scalar_read() || !partition.protected_lance_sql_pin().empty()) {
      const auto& proof = partition.protected_lance_scalar_read();
      if (!partition.has_protected_lance_scalar_read() || partition.protected_lance_sql_pin().size() != 125 ||
          !partition.has_accepted_snapshot() || partition.has_external_lance() || partition.has_exact_read_receipts() ||
          !storage.has_s3() || !proof.has_original_manifest() || proof.original_data_size() < 1 || proof.original_data_size() > 256) {
        throw std::invalid_argument("Incomplete protected SQL immutable read source");
      }
      std::vector<const protocol::v2::LanceReadObjectReceipt*> members{&proof.original_manifest()};
      for (const auto& receipt : proof.original_data()) members.push_back(&receipt);
      owners_ = std::make_unique<LanceOriginalReadOwners>(partition.accepted_snapshot(), members, storage, originalTenant,
          std::move(originalLease), originalDeadlineEpochMs, until, std::move(originalFactory));
      return;
    }
    if (partition.has_accepted_snapshot() == partition.has_external_lance() || !partition.has_exact_read_receipts()
        || storage.has_qualified_external_lance_read() != partition.has_external_lance()) {
      throw std::invalid_argument("Selected Lance read requires its original admitted owner");
    }
    const auto& receipts = partition.exact_read_receipts();
    if (!receipts.has_manifest() || receipts.objects_size() > 256 || receipts.physical_projection_size() == 0) {
      throw std::invalid_argument("Selected Lance read requires its original partition receipt cohort");
    }
    std::vector<const protocol::v2::LanceReadObjectReceipt*> members{&receipts.manifest()};
    members.reserve(static_cast<size_t>(receipts.objects_size()) + 1);
    for (const auto& receipt : receipts.objects()) members.push_back(&receipt);
    if (partition.has_external_lance()) {
      owners_ = std::make_unique<LanceOriginalReadOwners>(partition.external_lance(), members, storage,
          originalTenant, std::move(originalLease), originalDeadlineEpochMs, until, std::move(originalFactory));
      return;
    }
    if (storage.has_qualified_lance_oss_selected_read()) {
      owners_ = std::make_unique<LanceOriginalReadOwners>(LanceOriginalReadOwners::OssSelectedReadTag{},
          partition.accepted_snapshot(), members, storage, originalTenant, std::move(originalLease),
          originalDeadlineEpochMs, until, std::move(originalFactory),
          storage.qualified_lance_oss_selected_read().task_sha256(), false);
      return;
    }
    owners_ = std::make_unique<LanceOriginalReadOwners>(partition.accepted_snapshot(), members,
        storage, originalTenant, std::move(originalLease), originalDeadlineEpochMs, until,
        std::move(originalFactory));
  }

  LanceSelectedReadOwners(const LanceSelectedReadOwners&) = delete;
  LanceSelectedReadOwners& operator=(const LanceSelectedReadOwners&) = delete;
  std::span<LanceCJoinedReadOwner> slots() noexcept { return owners_->slots(); }
 private:
  std::unique_ptr<LanceOriginalReadOwners> owners_;
};

}  // namespace pangrova::lance
