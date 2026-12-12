#include "engine/velox/runner/MaintenanceSortExecution.h"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <stdexcept>
#include <utility>

#include "engine/velox/runtime/NativeEngineLifecycle.h"
#include "engine/velox/runner/TaskStatsEncoding.h"
#include "velox/exec/Operator.h"
#include "velox/exec/Task.h"

namespace pangrova::velox {

MaintenanceSortExecution::MaintenanceSortExecution(VeloxTaskRunnerConfig config,
    MaintenanceSortInputSpec input, const std::vector<MaintenanceSortKey>& keys)
    : expected_rows_(input.expected_rows), require_active_(input.require_active) {
  if (config.task_id.empty() || config.query_id.empty() || config.deadline_epoch_ms <= 0
      || config.max_memory_bytes <= 0 || !config.spill_enabled || config.max_spill_bytes <= 0
      || config.max_drivers <= 0 || config.spill_directory.empty()
      || !std::filesystem::path(config.spill_directory).is_absolute()
      || config.executor_handle != 0 || config.is_result_task || config.is_shuffle_task
      || config.shuffle_output_spec.has_value() || !config.build_key_ordinals.empty()
      || input.max_batch_rows <= 0 || input.max_batch_bytes <= 0) {
    throw std::invalid_argument("Maintenance sort requires its original finite Native resource scope");
  }
  config.preferred_output_batch_rows = static_cast<int32_t>(
      std::min<int64_t>(config.preferred_output_batch_rows, input.max_batch_rows));
  config.max_output_batch_bytes = std::min(config.max_output_batch_bytes, input.max_batch_bytes);
  if (config.preferred_output_batch_rows <= 0 || config.max_output_batch_bytes <= 0) {
    throw std::invalid_argument("Maintenance sort requires finite batch output");
  }
  auto plan = makeMaintenanceSortPlan(std::move(input), keys);
  runner_ = std::make_shared<VeloxTaskRunner>(config, std::move(plan), &queue_);
}

void MaintenanceSortExecution::run(
    const std::function<void(const facebook::velox::RowVectorPtr&)>& output) {
  if (started_ || closed_ || !output) throw std::logic_error("Maintenance sort scope cannot be reused");
  started_ = true;
  require_active_();
  runner_->start({});
  auto nativeExecutor = pangrova::jni::NativeEngineLifecycle::instance().executor();
  if (!nativeExecutor) throw std::runtime_error("Maintenance sort requires the installed Native executor");
  completion_.emplace(runner_->startAsync().via(nativeExecutor.get()));
  int64_t rows = 0;
  for (;;) {
    require_active_();
    facebook::velox::RowVectorPtr batch;
    const auto state = queue_.pop(batch, std::chrono::milliseconds(100));
    if (state == executor::PopResult::DATA) {
      if (!batch || batch->size() <= 0 || batch->size() > expected_rows_ - rows) {
        throw std::runtime_error("Maintenance sort output differs from its admitted row count");
      }
      output(batch);
      rows += batch->size();
    } else if (state == executor::PopResult::CLOSED || (completion_->isReady() && queue_.size() == 0)) {
      break;
    }
  }
  bool success = std::move(*completion_).get();
  completion_.reset();
  if (!success) throw std::runtime_error("Maintenance sort Native task did not finish successfully");
  if (rows != expected_rows_) throw std::runtime_error("Maintenance sort output lost original rows");
  require_active_();
  succeeded_ = true;
}

MaintenanceSortExecution::Statistics MaintenanceSortExecution::statistics() const {
  if (!succeeded_ || closed_) {
    throw std::logic_error("Maintenance sort statistics require its actual successful task");
  }
  auto* task = runner_->veloxTask();
  if (!task) throw std::logic_error("Maintenance sort lost its original Native task");
  const auto snapshot = task->taskStats();
  uint64_t runs = 0;
  for (const auto& pipeline : snapshot.pipelineStats) {
    for (const auto& op : pipeline.operatorStats) {
      const auto found = op.runtimeStats.find(std::string(facebook::velox::exec::Operator::kSpillRuns));
      if (found != op.runtimeStats.end() && found->second.sum > 0) {
        runs += static_cast<uint64_t>(found->second.sum);
      }
    }
  }
  return {task->taskId(), encodeNativeTaskStats(snapshot), runs, task->pool()->root()->stats().peakBytes};
}

void MaintenanceSortExecution::close() {
  if (closed_) return;
  // Wake any driver waiting for output backpressure, then join actual
  // completion and release queued vectors before the Native task's deletion.
  queue_.close();
  runner_->cancel();
  if (completion_) {
    completion_->wait();
    completion_.reset();
  }
  queue_.drain();
  runner_->releaseTaskAndWaitForDeletion();
  runner_.reset();
  closed_ = true;
}

}  // namespace pangrova::velox
