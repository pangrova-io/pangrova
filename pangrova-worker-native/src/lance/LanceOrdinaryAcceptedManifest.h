#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::resource { class TaskObjectReadBudget; }

namespace pangrova::lance {

// The original ordinary writer/finalizer supplies the already admitted base reference and
// manifest receipt from its durable accepted closure. This only reads that immutable object;
// it does not admit a public scan, mint a receipt, or obtain credentials.
std::string readOrdinaryAcceptedManifest(
    const protocol::v2::AcceptedSourceSnapshotRef& accepted,
    const protocol::v2::LanceReadObjectReceipt& manifest,
    const protocol::v2::ObjectStoreExecutionBinding& originalLocalStorage,
    const std::string& originalTenant,
    const std::shared_ptr<resource::TaskObjectReadBudget>& originalBudget,
    uint64_t deadlineEpochMs);

}  // namespace pangrova::lance
