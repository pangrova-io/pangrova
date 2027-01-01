#include "lance/LanceSqlReadPurpose.h"
// TaskExecutor: Orchestrator that delegates to TaskLifecycle,
// PlanExecutionDriver, and TaskOutputRouter.
//
// Lifecycle: PENDING → RUNNING → FLUSHING → FINISHED/FAILED/CANCELLED
// Terminal states are monotonic — no further transitions once reached.
#include "engine/executor/driver/TaskExecutor.h"
#include "engine/executor/driver/SelectedSourceReads.h"
#include "lance/SelectedLanceReadUnit.h"

#include <chrono>
#include <stdexcept>
#include <utility>

#include "jni/RuntimeInitializer.h"
#include "pangrova/protocol/v2/result.pb.h"
#include "engine/velox/runner/VeloxTaskRunner.h"

// Logging for dynamic filter column index out-of-bounds warnings.
#include "engine/observability/PangrovaLog.h"
#include "engine/velox/exchange/PendingEndpointRegistry.h"

namespace pangrova::executor {

const std::string& TaskExecutor::callbackContext() const { return config_.callback_context; }
bool TaskExecutor::isResultTask() const { return config_.is_result_task; }

void attachOriginalSelectedLanceReads(TaskExecutorConfig& config) {
  using namespace protocol::v2;
  struct StorageOwner final {
    std::shared_ptr<const ObjectStoreExecutionBinding> storage;
    std::shared_ptr<const lance::LanceStorageContext> authority;
  };
  std::unordered_map<std::string, StorageOwner> owners;
  for (auto& split : config.splits) {
    if (split.file_format != pangrova::split::FileFormatType::LANCE) continue;
    FileSplitDetail detail;
    if (!detail.ParseFromString(split.lance_read_unit)) {
      throw std::invalid_argument("Invalid original parsed Lance read unit");
    }
    const bool scalar = detail.has_lance_scalar_index();
    const bool official = detail.has_lance_official_index();
    const bool history = detail.has_lance_realtime_history();
    const bool protectedRead = detail.has_scan_partition() && lance::hasSqlRead(detail.scan_partition());
    if (!protectedRead && !scalar && !official && !history && (!detail.has_scan_partition() ||
        !detail.scan_partition().has_exact_read_receipts())) continue;
    const auto& partition = detail.scan_partition();
    const auto& lookup = detail.lance_scalar_index();
    const auto& ranked = detail.lance_official_index();
    const auto& events = detail.lance_realtime_history();
    const auto& accepted = scalar ? lookup.accepted_snapshot()
        : official ? ranked.accepted_snapshot() : history ? events.stage().accepted_base()
        : partition.accepted_snapshot();
    const auto& external = partition.external_lance();
    const bool observed = partition.has_external_lance();
    const auto& catalog = observed ? external.catalog() : accepted.catalog();
    const auto& tenant = observed ? external.tenant_id() : accepted.tenant_id();
    const auto& uri = observed ? external.dataset_uri() : accepted.dataset_uri();
    const auto& id = observed ? external.registration_id() : accepted.table_id();
    const auto version = observed ? external.version() : accepted.version();
    const bool read = config.task_type == TASK_KIND_READ && config.operator_bindings.empty();
    // Durable claims start at attempt zero. Authority comes from the owner and both fences.
    const bool retainedCompute = config.task_type == TASK_KIND_SHUFFLE_WRITE &&
        config.operator_bindings.empty() && !config.is_result_task && config.shuffle_execution.has_value() &&
        config.num_shuffle_partitions > 0 && config.control_epoch != 0 &&
        config.fencing_token != 0;
    bool exportPartition = false;
    if (config.task_type == TASK_KIND_BACKGROUND_EXPORT && config.operator_bindings.size() == 1) {
      const auto& binding = config.operator_bindings.begin()->second;
      const auto& output = binding.output_artifact();
      exportPartition = binding.has_output_artifact() && output.has_tabular_output_schema() &&
          output.execution_kind() == ARTIFACT_EXECUTION_KIND_EXPORT &&
          output.work_kind() == ARTIFACT_WORK_KIND_RELATIONAL_PARTITION;
    }
    if ((scalar ? (!read || !split.selected_scalar_qualified || !lookup.has_accepted_snapshot()
                          || !lookup.has_exact_read_receipts())
                : official ? (!read || !split.selected_official_index_qualified || split.official_read_intent.empty()
                    || !ranked.has_accepted_snapshot() || !ranked.has_exact_read_receipts())
                : history ? (!read || !split.selected_realtime_history_qualified ||
                    !events.has_stage() || !events.stage().has_accepted_base() || !events.has_manifest())
                : protectedRead ? (!read || !config.is_result_task || !partition.has_accepted_snapshot() ||
                    partition.has_exact_read_receipts() || observed || split.selected_oss_qualified || lance::sqlReadPin(partition).size() != 125 ||
                    split.data_object_id != lance::visitSqlRead(partition,[](const auto& p){return p.physical_id();}))
                : observed ? (!read || !split.selected_oss_qualified || partition.has_accepted_snapshot())
                : ((!read && !exportPartition && !retainedCompute) || !partition.has_accepted_snapshot()))
        || split.selected_lance || !(observed ? external.has_catalog() : accepted.has_catalog()) ||
        tenant != config.tenant_id || config.tenant_id.empty() ||
        uri != split.file_path || std::to_string(version) != split.source_snapshot ||
        (!protectedRead && !scalar && !official && !history && split.data_object_id != id + ":" + std::to_string(version) + ":" +
            std::to_string(partition.partition_id())) || split.start_offset != 0 || split.length != 0 ||
        config.deadline_epoch_ms <= 0 || config.resource_limit.max_object_store_read_bytes <= 0 ||
        config.resource_limit.max_memory_bytes <= 0 || config.owner_id.empty() ||
        config.owner_incarnation.empty() || config.owner_fencing_token == 0) {
      throw std::invalid_argument("Selected Lance read requires its original admitted task and bounded grant");
    }
    // The parser supplied this canonical Worker-local storage binding from
    // the actual resolved deployment. Reuse one local owner per exact binding.
    auto found = owners.find(split.storage_binding);
    if (found == owners.end()) {
      auto storage = std::make_shared<ObjectStoreExecutionBinding>();
      if (!storage->ParseFromString(split.storage_binding) ||
          (split.selected_oss_qualified ? (!storage->has_oss() || storage->has_s3())
                                        : (!storage->has_s3() || storage->has_oss())) ||
          storage->tenant_id() != config.tenant_id || !storage->has_catalog()) {
        throw std::invalid_argument("Selected Lance read requires its original local provider storage");
      }
      std::shared_ptr<const lance::LanceStorageContext> authority;
      if (!split.selected_oss_qualified && !protectedRead) {
        authority = std::make_shared<const lance::LanceStorageContext>(split.storage_binding);
      }
      found = owners.emplace(split.storage_binding, StorageOwner{std::move(storage), std::move(authority)}).first;
    }
    if (found->second.storage->catalog().SerializeAsString() != catalog.SerializeAsString()) {
      throw std::invalid_argument("Selected Lance read differs from its original resolved catalog");
    }
    if (scalar) {
      if (!found->second.storage->has_qualified_lance_scalar_read()) {
        throw std::invalid_argument("Original scalar local admission evidence is absent");
      }
      auto unit = split.selected_oss_qualified
          ? lance::SelectedLanceReadUnit::fromOriginalOssScalar(lookup, found->second.storage)
          : lance::SelectedLanceReadUnit::fromOriginalS3Scalar(
                lookup, found->second.storage, found->second.authority);
      if (unit->dataObjectId() != split.data_object_id) {
        throw std::invalid_argument("Original scalar selected identity differs");
      }
      split.selected_lance = std::move(unit);
    } else if (official) {
      if (!found->second.storage->has_qualified_lance_official_index_read()) {
        throw std::invalid_argument("Original official local admission evidence is absent");
      }
      auto unit = lance::SelectedLanceReadUnit::fromOriginalS3Official(
          ranked, found->second.storage, found->second.authority);
      if (unit->dataObjectId() != split.data_object_id) {
        throw std::invalid_argument("Original official selected identity differs");
      }
      split.selected_lance = std::move(unit);
    } else if (history) {
      if (!found->second.storage->has_qualified_lance_realtime_history_read()) {
        throw std::invalid_argument("Original retained event local read evidence is absent");
      }
      auto unit = lance::SelectedLanceReadUnit::fromOriginalS3History(
          events, found->second.storage, found->second.authority);
      if (unit->dataObjectId() != split.data_object_id) {
        throw std::invalid_argument("Original retained event selection identity differs");
      }
      split.selected_lance = std::move(unit);
    } else if (protectedRead) {
      split.selected_lance = lance::SelectedLanceReadUnit::fromProtectedS3(partition, found->second.storage);
    } else if (split.selected_oss_qualified) {
      if (!read || (!split.selected_oss_tensor_qualified && config.splits.size() != 1)) {
        throw std::invalid_argument("Original OSS Dataset requires its admitted read-only partition scope");
      }
      split.selected_lance = lance::SelectedLanceReadUnit::fromOriginalOss(partition, found->second.storage);
    } else {
      split.selected_lance = lance::SelectedLanceReadUnit::fromOriginalS3(
          partition, found->second.storage, found->second.authority);
    }
  }
}


TaskExecutor::TaskExecutor(TaskExecutorConfig config)
    : config_(std::move(config)),
      router_(config_.num_shuffle_partitions,
              config_.output_queue_capacity,
              config_.shuffle_queue_capacity,
              static_cast<size_t>(config_.resource_limit.max_shuffle_buffer_bytes),
              config_.queue_poll_timeout),
      trace_id_(config_.trace_id) {
  execution_driver_ = std::make_unique<PlanExecutionDriver>(
      config_, lifecycle_, router_.outputQueue(),
      router_.serializedShuffleQueue(), metrics_collector_);
  startDeadlineWatchdog();
}

TaskExecutor::~TaskExecutor() {
  try {
    release();
  } catch (const std::exception& error) {
    PANGROVA_LOG(ERROR) << "event=task_destructor_release_failed task_id=" << config_.task_id
                       << " error=" << error.what();
  }
}

void TaskExecutor::start(std::function<void()> on_result_ready) {
  if (on_result_ready && !isResultTask()) {
    throw std::invalid_argument("Result readiness requires an OUTPUT executor");
  }
  auto execution_control = acquireExecutionStart();
  if (isExecutionReleased()) {
    throw std::runtime_error("Cannot start a released Native executor: " + config_.task_id);
  }
  if (!lifecycle_.transitionTo(ExecutorState::RUNNING)) {
    throw std::runtime_error(
        "Cannot start task " + config_.task_id +
        ": invalid state transition");
  }
  execution_driver_->executeAsync(std::move(on_result_ready));
}

void TaskExecutor::bindHandle(int64_t executor_handle, const TaskFailureReporter& failure_reporter) {
  if (executor_handle <= 0) {
    throw std::invalid_argument("executor handle must be positive");
  }
  if (config_.executor_handle != 0) {
    throw std::logic_error("executor handle is already bound for task " +
                           config_.task_id);
  }
  if (lifecycle_.state() != ExecutorState::PENDING) {
    throw std::logic_error("executor handle must be bound before task start");
  }
  config_.executor_handle = executor_handle;
  config_.failure_reporter = &failure_reporter;
}

void TaskExecutor::cancel() {
  stopExecution();
  if (config_.is_result_task) execution_driver_->discardResultOutput();
}

void TaskExecutor::stopExecution() {
  sealShuffleStarts();
  stopDeadlineWatchdog();
  if (lifecycle_.isTerminal()) return;
  if (!router_.abortShuffle()) return;  // committed producer wins
  execution_driver_->cancel();
  router_.closeAll();
  lifecycle_.transitionTo(ExecutorState::CANCELLED);
}

void TaskExecutor::release() {
  {
    std::unique_lock<std::mutex> lock(release_mutex_);
    release_cv_.wait(lock, [this] { return !release_in_progress_; });
    if (isExecutionReleased()) return;
    release_in_progress_ = true;
  }
  try {
    releaseInternal();
    std::lock_guard<std::mutex> lock(release_mutex_);
    release_in_progress_ = false;
    release_cv_.notify_all();
  } catch (...) {
    std::lock_guard<std::mutex> lock(release_mutex_);
    release_in_progress_ = false;
    release_cv_.notify_all();
    throw;
  }
}

void TaskExecutor::releaseInternal() {
  closeShuffleRegistration();
  stopDeadlineWatchdog();
  if (lifecycle_.state() != ExecutorState::FINISHED) {
    router_.abortShuffle();
  }
  stopExecution();
  if (execution_driver_) {
    execution_driver_->join();
  }
  // F-NATIVE-EXEC-05: Use drainUnconsumedOutput() for consistent cleanup.
  drainUnconsumedOutput();
  if (execution_driver_) execution_driver_->release();
  if (config_.executor_handle > 0) {
    pangrova::velox::PendingEndpointRegistry::instance().discardExecutor(
        config_.executor_handle);
  }
  execution_released_.store(true, std::memory_order_release);
}

void TaskExecutor::startDeadlineWatchdog() {
  if (config_.deadline_epoch_ms <= 0) {
    return;
  }
  const auto now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count();
  if (config_.deadline_epoch_ms <= now_ms) {
    failDeadline();
    return;
  }
  deadline_thread_ = std::thread([this] {
    const auto deadline = std::chrono::system_clock::time_point(
        std::chrono::milliseconds(config_.deadline_epoch_ms));
    std::unique_lock<std::mutex> lock(deadline_mutex_);
    while (!deadline_stop_ && !lifecycle_.isTerminal()) {
      const auto now = std::chrono::system_clock::now();
      if (now >= deadline) {
        lock.unlock();
        failDeadline();
        return;
      }
      const auto poll_at = now + std::chrono::milliseconds(100) < deadline
          ? now + std::chrono::milliseconds(100)
          : deadline;
      if (deadline_cv_.wait_until(
              lock, poll_at, [this] { return deadline_stop_; })) {
        return;
      }
    }
  });
  deadline_thread_id_ = deadline_thread_.get_id();
}

void TaskExecutor::stopDeadlineWatchdog() {
  std::thread joining;
  {
    std::unique_lock<std::mutex> lock(deadline_mutex_);
    deadline_stop_ = true;
    deadline_cv_.notify_all();
    if (deadline_thread_id_ == std::this_thread::get_id()) return;
    deadline_cv_.wait(lock, [this] { return !deadline_join_in_progress_; });
    if (deadline_thread_.joinable() &&
        deadline_thread_.get_id() != std::this_thread::get_id()) {
      joining = std::move(deadline_thread_);
      deadline_join_in_progress_ = true;
    }
  }
  deadline_cv_.notify_all();
  if (joining.joinable()) {
    joining.join();
    std::lock_guard<std::mutex> lock(deadline_mutex_);
    deadline_join_in_progress_ = false;
    deadline_cv_.notify_all();
  }
}

void TaskExecutor::failDeadline() {
  sealShuffleStarts();
  if (lifecycle_.isTerminal()) {
    return;
  }
  if (!router_.abortShuffle()) {
    return;  // committed producer wins
  }
  execution_driver_->cancel();
  router_.closeAll();
  lifecycle_.notifyTaskFailed(
      "Task deadline exceeded: task_id=" + config_.task_id +
      " deadline_epoch_ms=" + std::to_string(config_.deadline_epoch_ms));
}

void TaskExecutor::drainUnconsumedOutput() {
  router_.drainOutputQueue();
}

int TaskExecutor::getNextBatch(
    facebook::velox::RowVectorPtr& row_vector) {
  auto s = lifecycle_.state();
  if (s == ExecutorState::FAILED) return kError;
  if (s == ExecutorState::CANCELLED) return kEof;
  // Try to pop a batch from the output queue. This works in any
  // non-terminal-error state including FINISHED — the queue may still
  // hold unconsumed data after the Velox task completed.
  if (router_.getNextBatch(row_vector, config_.queue_poll_timeout)) {
    return kDataAvailable;
  }
  // Re-read state after blocking pop — it may have changed.
  s = lifecycle_.state();
  if (s == ExecutorState::FINISHED || s == ExecutorState::CANCELLED) {
    return kEof;
  }
  if (s == ExecutorState::FLUSHING) {
    auto* queue = router_.outputQueue();
    if (queue && queue->isClosed() && queue->size() == 0) {
      // P0-7: Before transitioning to FINISHED, check if the execution
      // driver reported an error. The queue may be closed+empty because
      // the Velox task failed (cleanup closes the queue), not because
      // all data was successfully produced.
      auto* runner = veloxTaskRunner();
      if (runner && !runner->errorMessage().empty()) {
        lifecycle_.notifyTaskFailed(runner->errorMessage());
        return kError;
      }
      lifecycle_.transitionTo(ExecutorState::FINISHED);
      return kEof;
    }
  }
  return (s == ExecutorState::FAILED) ? kError : kNotReady;
}

ExecutorState TaskExecutor::state() const { return lifecycle_.state(); }

ExecutorState TaskExecutor::awaitTerminal(std::chrono::milliseconds timeout) const {
  return lifecycle_.awaitTerminal(timeout);
}
std::string TaskExecutor::taskId() const { return config_.task_id; }

std::string TaskExecutor::queryId() const { return config_.query_id; }

int32_t TaskExecutor::stageId() const { return config_.stage_id; }

int32_t TaskExecutor::partitionId() const { return config_.partition_id; }

uint64_t TaskExecutor::planEpoch() const { return config_.plan_epoch; }

uint32_t TaskExecutor::attemptId() const { return config_.attempt_id; }

uint64_t TaskExecutor::fencingToken() const { return config_.fencing_token; }

uint64_t TaskExecutor::controlEpoch() const {
  return config_.control_epoch;
}

const std::string& TaskExecutor::ownerId() const {
  return config_.owner_id;
}

const std::string& TaskExecutor::ownerIncarnation() const {
  return config_.owner_incarnation;
}

uint64_t TaskExecutor::ownerFencingToken() const {
  return config_.owner_fencing_token;
}

const std::vector<split::SplitConfig>& TaskExecutor::splits() const {
  return config_.splits;
}

const std::unordered_map<
    std::string, pangrova::protocol::v2::OperatorBinding>&
TaskExecutor::operatorBindings() const {
  return config_.operator_bindings;
}

int64_t TaskExecutor::deadlineEpochMs() const {
  return config_.deadline_epoch_ms;
}

int64_t TaskExecutor::nativeMemoryLimitBytes() const {
  return config_.resource_limit.max_memory_bytes;
}

int32_t TaskExecutor::shufflePartitionCount() const {
  return config_.num_shuffle_partitions;
}

bool TaskExecutor::usesLocalDiskShuffle() const {
  return config_.shuffle_persistence_mode ==
      pangrova::protocol::v2::SHUFFLE_PERSISTENCE_MODE_MEMORY_AND_DISK;
}

bool TaskExecutor::usesExternalShuffle() const {
  return config_.shuffle_execution.has_value();
}

int64_t TaskExecutor::executorHandle() const {
  return config_.executor_handle;
}
std::string TaskExecutor::errorMessage() const {
  return lifecycle_.errorMessage();
}

TaskLifecycle::Snapshot TaskExecutor::lifecycleSnapshot() const {
  return lifecycle_.snapshot();
}

void TaskExecutor::recordExecutionError(
    const protocol::v2::ExecutionError& error) {
  lifecycle_.recordExecutionError(error);
}

void TaskExecutor::recordResultStreamFinished(const protocol::v2::NativeResultDeliveryStats& delivery) {
  if (!config_.is_result_task || !lifecycle_.finishResultStream(delivery)) {
    throw std::logic_error("Cannot finish delivery for an inactive result task");
  }
}

void TaskExecutor::recordResultStreamFailure(const std::string& message) {
  protocol::v2::ExecutionError error;
  error.set_error_class(protocol::v2::ERROR_CLASS_RESULT_VALIDATION);
  error.set_code("RESULT_STREAM_FAILED");
  error.set_message(message.substr(0, 4096));
  error.set_retryable(false);
  error.set_failed_component("native-result-stream");
  lifecycle_.recordExecutionError(error);
  lifecycle_.notifyTaskFailed(error.message());
}

std::string TaskExecutor::nativeStackTrace() const {
  return lifecycle_.nativeStackTrace();
}

std::optional<protocol::v2::ArtifactWorkReport>
TaskExecutor::artifactWorkReport() const {
  return config_.artifact_report_state
      ? config_.artifact_report_state->snapshot()
      : std::nullopt;
}

void TaskExecutor::injectDynamicFilter(const protocol::v2::RuntimeFilterBinding& binding) {
  if (!execution_driver_) {
    throw std::runtime_error(
        "TaskExecutor: Native execution driver is unavailable");
  }
  execution_driver_->injectDynamicFilter(binding);
}

void TaskExecutor::setTraceId(const std::string& trace_id) {
  trace_id_ = trace_id;
  config_.trace_id = trace_id;
}

void TaskExecutor::notifyTaskFailed(const std::string& message) {
  sealShuffleStarts();
  if (!router_.abortShuffle()) return;  // committed producer wins
  execution_driver_->cancel();
  router_.closeAll();
  lifecycle_.notifyTaskFailed(message);
}

OutputQueue* TaskExecutor::outputQueue() { return router_.outputQueue(); }

pangrova::shuffle::SerializedShuffleQueue* TaskExecutor::serializedShuffleQueue() {
  return router_.serializedShuffleQueue();
}

observability::NativeMetricsCollector& TaskExecutor::metricsCollector() {
  return metrics_collector_;
}

std::optional<std::string> TaskExecutor::writeOutputMetadataDigest() const {
  return execution_driver_ ? execution_driver_->writeOutputMetadataDigest() : std::nullopt;
}

std::optional<protocol::v2::NativeObjectReadStats> TaskExecutor::objectReadStats() const {
  return execution_driver_ ? execution_driver_->objectReadStats() : std::nullopt;
}

std::optional<protocol::v2::NativeTaskStats> TaskExecutor::collectTaskStats() const {
  auto stats = execution_driver_ ? execution_driver_->collectTaskStats() : std::nullopt;
  if (!stats) return std::nullopt;
  if (state() != ExecutorState::FINISHED) stats->clear_build_key_summaries();
  // Preserve the execution driver's own physical storage/cache metrics. No model
  // response cache participates in Native tasks or overwrites these wire fields.
  stats->set_shuffle_payload_bytes(router_.shufflePayloadBytes());
  return stats;
}

bool TaskExecutor::hasFinalTaskStats() const {
  return execution_driver_ && execution_driver_->hasFinalTaskStats();
}

velox::VeloxTaskRunner* TaskExecutor::veloxTaskRunner() const {
  if (!execution_driver_) {
    return nullptr;
  }
  return execution_driver_->veloxTaskRunner();
}

void TaskExecutor::watchResultDrain(std::function<void()> listener) const {
  if (!isResultTask() || state() != ExecutorState::FINISHED || isExecutionReleased()) {
    throw std::logic_error("Result drain listener requires a finished, live result executor");
  }
  execution_driver_->watchResultDrain(std::move(listener));
}

}  // namespace pangrova::executor
