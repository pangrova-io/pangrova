#pragma once

#include "engine/resource/OrdinaryFileCustody.h"
#include "pangrova/protocol/v2/task.pb.h"
#include "pangrova/protocol/v2/result.pb.h"

#include <functional>
#include <memory>
#include <optional>

namespace facebook::velox::memory { class MemoryPool; }
namespace pangrova::resource { class TaskObjectReadBudget; }

namespace pangrova::lance {
class LanceOrdinaryFileStage;

// Complete two original immutable slots in order under the exact same issued
// task. The returned official *uncommitted* fragment never publishes the table.
// The current private cohort is nonempty initial CREATE only; its empty
// transaction has a separate official proof path and cannot invent DATA.
protocol::v2::LanceWriteFragment deliverOriginalOrdinaryWrite(
    LanceOrdinaryFileStage& stage, const std::string& serializedOriginalBinding,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant,
    resource::OrdinaryFileCustody& receipts, const std::shared_ptr<facebook::velox::memory::MemoryPool>& pool,
    const std::shared_ptr<resource::TaskObjectReadBudget>& readBudget,
    uint64_t inputBytes, uint64_t writeBytes, uint64_t deadlineEpochMs,
    const std::function<void()>& checkpoint);
}  // namespace pangrova::lance
