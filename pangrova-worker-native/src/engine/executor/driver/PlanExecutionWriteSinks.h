#pragma once

#include <memory>
#include <optional>
#include <vector>
#include "engine/resource/VerifiedTabularRangeReader.h"
#include <string>
#include "engine/executor/driver/WriteOutputDrain.h"
#include "engine/executor/queue/OutputQueue.h"
#include "velox/type/Type.h"

namespace facebook::velox::memory { class MemoryPool; }
namespace pangrova::lance { class LanceBatchWriter; class LancePhysicalBatchWriter; class LanceBlobInputWriter; class LanceOrdinaryFileStage; }
namespace pangrova::resource { class TaskObjectReadBudget; }
namespace pangrova::observability { class NativeMetricsCollector; }
namespace pangrova::shuffle { class SerializedShuffleQueue; }

namespace pangrova::executor {
struct TaskExecutorConfig;
struct WriteConfigInfo;
struct WorkerLocalSpillPolicy;

struct PhysicalWriterOwner {
  observability::NativeMetricsCollector& metrics;
  std::shared_ptr<lance::LancePhysicalBatchWriter>& writer;
};

// On the existing Java SDK sink route, returns the exact closed output metadata SHA-256.
std::optional<std::string> drainOutputToWriter(OutputQueue* queue, const WriteConfigInfo& config,
    const std::string& taskId, const facebook::velox::RowTypePtr& outputType,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
    const WriteProducerOutcomeRef& outcome);
void drainOutputToLance(OutputQueue* queue, const WriteConfigInfo& config,
    const std::string& taskId, const std::string& tenantId,
    const facebook::velox::RowTypePtr& outputType,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
    const WriteProducerOutcomeRef& outcome,
    std::shared_ptr<lance::LanceBatchWriter>& taskWriter);
// Original nonempty ordinary producer: both DATA and official TRANSACTION
// are durably verified before emitting its uncommitted fragment.
void drainOutputToOrdinaryLance(OutputQueue* queue, const TaskExecutorConfig& task,
    const facebook::velox::RowTypePtr& outputType,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
    const WorkerLocalSpillPolicy& spillPolicy,
    const std::shared_ptr<resource::TaskObjectReadBudget>& readBudget,
    const WriteProducerOutcomeRef& outcome, std::shared_ptr<lance::LanceOrdinaryFileStage>& stageOwner);
// Private producer sink, not a public write route or a provider receipt.
// The allocation owner retains the local files, chooses a winner and persists
// its actual object receipts before any independent Blob stage publication.
std::optional<std::vector<resource::TabularRangeFile>> drainOutputToOriginalLanceInput(
    OutputQueue* queue, const WriteProducerOutcomeRef& outcome,
    lance::LanceBlobInputWriter& writer);
// The private host has already issued every immutable object slot in the
// actual task journal. Final success publishes the entire original receipt.
void drainOutputToRetainedLanceInput(OutputQueue* queue, const TaskExecutorConfig& task,
    const facebook::velox::RowTypePtr& outputType,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
    const WorkerLocalSpillPolicy& spillPolicy, const WriteProducerOutcomeRef& outcome);
void drainOutputToPhysicalWriter(OutputQueue* queue, const TaskExecutorConfig& task,
    const facebook::velox::RowTypePtr& outputType,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
    const WorkerLocalSpillPolicy& spillPolicy, const WriteProducerOutcomeRef& outcome,
    PhysicalWriterOwner owner);
void drainShuffleToEgress(pangrova::shuffle::SerializedShuffleQueue* queue,
    const TaskExecutorConfig& config);
}  // namespace pangrova::executor
