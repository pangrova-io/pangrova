#pragma once

#include <memory>
#include <stdexcept>
#include <string>
#include <utility>

#include "lance/LanceSelectedReadOwners.h"
#include "lance/LanceStorageContext.h"
#include "engine/resource/s3/S3ScopedVersionReader.h"

namespace pangrova::lance {

// Process-local qualified original read only. TaskRequestParser deliberately
// cannot construct this value from a network FileDetail. The existing
// separately qualified source/materialization admission still owns creation.
struct SelectedLanceReadUnit final {
  const protocol::v2::ScanPartitionDetail partition;
  const std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage;
  const LanceSelectedReadOwners::Factory retainedFactory;

  // From the already resolved immutable Worker-local original storage
  // authority; no lookup, credentials refresh, or alternate source route.
  static std::shared_ptr<const SelectedLanceReadUnit> fromOriginalS3(
      protocol::v2::ScanPartitionDetail partition,
      std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage,
      std::shared_ptr<const LanceStorageContext> authority) {
    if (!storage || !authority || !storage->has_s3() || !partition.has_accepted_snapshot()) {
      throw std::invalid_argument("Selected source requires its original resolved Worker-local S3 authority");
    }
    auto factory = [storage, authority, accepted = partition.accepted_snapshot()](const auto& original) {
      return resource::openScopedS3RetainedReader(authority->get(), accepted, original,
          *storage, storage->tenant_id());
    };
    return std::make_shared<const SelectedLanceReadUnit>(
        SelectedLanceReadUnit{std::move(partition), std::move(storage), std::move(factory)});
  }
};

}  // namespace pangrova::lance
