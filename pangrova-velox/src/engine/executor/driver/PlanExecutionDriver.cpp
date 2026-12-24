#include "engine/executor/driver/PlanExecutionDriver.h"

#include <algorithm>
#include <chrono>
#include <stdexcept>
#include <folly/ScopeGuard.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/futures/Future.h>

#include "engine/executor/driver/PlanExecutionConfiguration.h"
#include "engine/executor/driver/PlanExecutionState.h"
#include "engine/executor/driver/PlanExecutionWriteSinks.h"
#include "engine/executor/driver/TaskExecutor.h"
#include "lance/SelectedLanceTaskFactory.h"
#include "engine/executor/NativeUnsupportedFeatureException.h"
#include "engine/plan/SubstraitPlanParser.h"
#include "jni/RuntimeInitializer.h"
#include "engine/observability/NativeTracer.h"
#include "engine/observability/PangrovaLog.h"
#include "engine/observability/SpanScope.h"
#include "pangrova/protocol/v2/runtime.pb.h"
#include "engine/shuffle/ShuffleEgressExecutor.h"
#include "velox/exec/Task.h"
#include "engine/velox/memory/VeloxMemoryGovernor.h"
#include "engine/velox/plan/VeloxPlanConverter.h"
#include "engine/velox/plan/OperatorMemoryResource.h"
#include "engine/velox/plan/RetrievalCandidateMemory.h"
#include "engine/velox/plan/TrainingReadTaskContext.h"
#include "lance/LanceRetainedBlobResultOperator.h"
#include "engine/velox/runtime/NativeEngineLifecycle.h"
#include "engine/velox/serde/CanonicalResultNullability.h"

namespace pangrova::executor {

void PlanExecutionDriver::signalCompletion() {
  if (!completion_signalled_.exchange(true)) completion_promise_.set_value();
}

void PlanExecutionDriver::executeVeloxPlan(const std::function<void()>& on_result_ready) {
  auto completion = folly::makeGuard([this] { signalCompletion(); });
  if (cancelled_.load()) return;
  std::shared_ptr<Execution> execution;
  try {
    std::unique_ptr<observability::SpanScope> span;
    if (!config_.trace_id.empty() && observability::NativeTracer::isInitialized()) {
      span = observability::NativeTracer::startSpanWithParent(
          config_.trace_id, config_.span_id, "native.task.execute");
    }
    execution = prepareExecution(span.get());
    if (!execution || !publishRunner(execution)) return;
    execution->runner->start(config_.splits);
    if (dispatchExecution(execution, on_result_ready)) completion.dismiss();
  } catch (...) {
    auto failure = std::current_exception();
    const auto cleanupErrors = stopExecution(execution);
    reportExecutionFailure(failure, "Velox execution failed", cleanupErrors);
  }
}

std::shared_ptr<PlanExecutionDriver::Execution>
PlanExecutionDriver::prepareExecution(observability::SpanScope* span) {
  std::unique_ptr<observability::SpanScope> conversionSpan;
  if (span && span->isValid()) {
    conversionSpan = observability::NativeTracer::startSpanWithParent(
        span->traceIdHex(), span->spanIdHex(), "native.plan.convert");
  }
  auto execution = std::make_shared<Execution>();
  execution->spillPolicy = resolveWorkerLocalSpillPolicy(
      config_.resource_limit.max_spill_bytes, jni::globalVeloxMemoryGovernor());
  auto context = std::make_shared<velox::ArtifactBuildTaskContext>();
  context->job_id = config_.query_id;
  context->page_id = config_.task_id;
  context->fencing_token = config_.fencing_token;
  context->scratch_directory = execution->spillPolicy.directory;
  context->max_input_bytes = static_cast<uint64_t>(
      std::max<int64_t>(0, config_.resource_limit.max_memory_bytes));
  context->max_spill_bytes = static_cast<uint64_t>(
      std::max<int64_t>(0, execution->spillPolicy.max_bytes));
  context->max_object_store_read_bytes = static_cast<uint64_t>(
      std::max<int64_t>(0, config_.resource_limit.max_object_store_read_bytes));
  context->max_object_store_write_bytes = static_cast<uint64_t>(
      std::max<int64_t>(0, config_.resource_limit.max_object_store_write_bytes));
  context->report_state = config_.artifact_report_state;
  for (const auto& [node, binding] : config_.operator_bindings) {
    (void)node;
    if (!binding.has_output_artifact()) continue;
    const auto& output = binding.output_artifact();
    bool generatedAnn = false;
    std::string generatedArtifact;
    std::string generatedGeneration;
    std::string generatedManifest;
    std::string manifestArtifact;
    for (const auto& dependency : output.dependencies()) {
      const auto& kind = dependency.kind();
      if (kind.rfind("GENERATED_VECTOR_", 0) != 0) continue;
      generatedAnn = true;
      if (kind == "GENERATED_VECTOR_ARTIFACT") {
        if (!generatedArtifact.empty()) throw std::runtime_error("Generated ANN repeats its original artifact");
        generatedArtifact = dependency.id();
        generatedGeneration = dependency.version();
      } else if (kind == "GENERATED_VECTOR_MANIFEST") {
        if (!generatedManifest.empty()) throw std::runtime_error("Generated ANN repeats its original manifest");
        manifestArtifact = dependency.id();
        generatedManifest = dependency.version();
      }
    }
    if (generatedAnn) {
      if (context->generated_ann_consumption || output.artifact_type() != "VECTOR_INDEX" ||
          generatedArtifact.empty() || generatedGeneration.empty() || generatedManifest.empty() ||
          manifestArtifact != generatedArtifact || output.expected_source_object_ids_size() != 1 ||
          output.expected_source_object_ids(0).empty()) {
        throw std::runtime_error("Generated ANN requires one exact source and original generated publication");
      }
      context->generated_ann_source_object = output.expected_source_object_ids(0);
      context->generated_ann_artifact = std::move(generatedArtifact);
      context->generated_ann_generation = std::move(generatedGeneration);
      context->generated_ann_manifest = std::move(generatedManifest);
      // Evidence only retains pipelined rows, not the full ANN build. Bound
      // its independent read-ahead share to an eighth of admitted memory.
      context->generated_ann_consumption = std::make_shared<artifact::GeneratedAnnConsumption>(
          context->max_input_bytes / 8);
    }
  }
  context->multipart_journals = config_.multipart_journals;
  context->storage_binding = config_.artifact_output_storage_binding;
  context->index_read_storage_by_node = config_.index_read_storage_by_node;
  context->generated_read_storage_by_node = config_.generated_read_storage_by_node;
  context->generated_input_witness_root = config_.generated_input_witness_root;
  context->generated_input_witness_storage = config_.generated_input_witness_storage;
  context->tenant_id = config_.tenant_id;
  context->deadline_epoch_ms = config_.deadline_epoch_ms;
  context->max_threads = static_cast<uint32_t>(std::max<int32_t>(1, config_.resource_limit.max_threads));
  context->read_budget = std::make_shared<resource::TaskObjectReadBudget>(
      context->max_object_store_read_bytes, config_.tenant_id);
  {
    std::lock_guard<std::mutex> lock(runner_mutex_);
    task_read_budget_ = context->read_budget;
    if (cancelled_.load()) task_read_budget_->requestCancel();
  }
  execution->artifactContext = std::move(context);
  substrait::Plan substrait_plan;
  if (config_.substrait_plan.empty() || !pangrova::plan::parseSubstraitPlan(
          config_.substrait_plan.data(), config_.substrait_plan.size(), &substrait_plan)) {
    throw std::runtime_error("Native task received an invalid Substrait plan");
  }
  // Immutable artifact preparation (retrieval and typed plan conversion)
  // precedes QueryCtx creation. Both use the same lazy governed task pool,
  // released before the execution pool is allocated.
  std::shared_ptr<facebook::velox::memory::MemoryPool> scratchRoot;
  std::shared_ptr<facebook::velox::memory::MemoryPool> scratchLeaf;
  std::unique_ptr<velox::OperatorMemoryResource> scratchResource;
  auto scratchOwner = [&]() -> resource::OwnerMemoryResource& {
    if (!scratchResource) {
      auto* governor = jni::globalVeloxMemoryGovernor();
      if (!governor) {
        throw std::runtime_error("Artifact preparation requires the live memory governor");
      }
      // Match the runner's existing explicit grant / legacy node-cap policy.
      const auto taskMaxBytes = config_.resource_limit.max_memory_bytes > 0
          ? config_.resource_limit.max_memory_bytes : governor->totalMemory();
      if (taskMaxBytes <= 0) {
        throw std::runtime_error("Artifact preparation has no memory grant");
      }
      scratchRoot = governor->createTaskPool(
          config_.query_id, config_.task_id + ".artifact-preparation", taskMaxBytes);
      scratchLeaf = scratchRoot->addLeafChild("artifact-preparation");
      scratchResource = std::make_unique<velox::OperatorMemoryResource>(scratchLeaf.get());
    }
    return *scratchResource;
  };
  auto checkpoint = [&] {
    if (cancelled_.load() || execution->artifactContext->read_budget->stopped()) {
      throw std::runtime_error("Artifact preparation cancelled");
    }
    if (config_.deadline_epoch_ms > 0 &&
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count() >= config_.deadline_epoch_ms) {
      throw std::runtime_error("Artifact preparation deadline expired");
    }
  };
  execution->retrieval = artifact::ArtifactRetrievalPlanner::prepare(
      substrait_plan, config_.operator_bindings, config_.splits,
      static_cast<uint64_t>(std::max<int64_t>(0, config_.resource_limit.max_object_store_read_bytes)),
      execution->artifactContext->read_budget, scratchOwner, checkpoint,
      config_.index_read_storage_by_node);
  auto candidate_grant = std::make_shared<velox::RetrievalCandidateGrant>(
      static_cast<uint64_t>(std::max<int64_t>(0, config_.resource_limit.max_candidate_bytes)));
  std::shared_ptr<lance::RetainedBlobResultContext> retained_blob_context;
  if (!config_.retained_blob_read_storage_binding.empty()) {
    retained_blob_context = std::make_shared<lance::RetainedBlobResultContext>();
    if (!retained_blob_context->task.ParseFromString(config_.callback_context)) {
      throw std::invalid_argument("Retained Blob result had no canonical current Worker task");
    }
    retained_blob_context->storage_binding = config_.retained_blob_read_storage_binding;
    retained_blob_context->read_budget = execution->artifactContext->read_budget;
  }
  velox::VeloxPlanConverter converter(config_.function_registry, config_.function_catalog,
      std::move(candidate_grant), scratchOwner, std::move(retained_blob_context));
  // The real effective Worker-local spill policy is narrower than the issued
  // grant when this node disables spill or supplies a smaller cap.
  converter.bindTemporalTaskResources(temporal::TemporalTaskResources{
      static_cast<uint64_t>(std::max<int64_t>(0, config_.resource_limit.max_memory_bytes)),
      execution->spillPolicy.enabled ? static_cast<uint64_t>(
          std::max<int64_t>(0, execution->spillPolicy.max_bytes)) : uint64_t{0},
      !config_.is_result_task && config_.shuffle_execution.has_value()
          && config_.shuffle_egress && config_.write_config.target_table.empty()
          && (config_.task_type == protocol::v2::TASK_KIND_READ
              || config_.task_type == protocol::v2::TASK_KIND_SHUFFLE_WRITE)
          && config_.shuffle_persistence_mode ==
              protocol::v2::SHUFFLE_PERSISTENCE_MODE_MEMORY_AND_REMOTE});
  std::shared_ptr<velox::TrainingReadTaskContext> training_context;
  if (config_.training_read_admitted) {
    training_context = std::make_shared<velox::TrainingReadTaskContext>(
        velox::TrainingReadTaskContext{config_.query_id, config_.deadline_epoch_ms,
            execution->artifactContext->max_object_store_read_bytes,
            static_cast<uint64_t>(std::min<int64_t>(config_.resource_limit.max_memory_bytes, 64LL << 20)),
            execution->artifactContext->read_budget, config_.training_read_storage_binding});
  }
  auto plan = converter.convertValidatedPlan(substrait_plan, config_.splits,
      config_.operator_bindings,
      execution->artifactContext, execution->retrieval->split_overrides,
      config_.num_shuffle_partitions, std::move(training_context));
  // The converter's scratch is synchronous and the plan retains only
  // immutable cache leases. Return the existing task grant before the
  // execution runner can allocate its own pool.
  scratchResource.reset();
  scratchLeaf.reset();
  scratchRoot.reset();
  if (!plan) throw std::runtime_error("Failed to convert Substrait plan to Velox PlanNode");
  execution->writeOutputType = plan->outputType();
  if (config_.write_config.lance_output) {
    // RelRoot carries the DML target's DFS names. Computed ROW values use
    // ordinal names inside Velox, even when SQL named every nested field.
    auto declared = velox::admittedCanonicalResultType(converter.resultOutputSchema());
    if (!declared->equivalent(*plan->outputType())) {
      throw std::invalid_argument("Lance write output differs from the planned target layout");
    }
    execution->writeOutputType = std::move(declared);
  }
  execution->singleMatchRequirements = converter.singleMatchJoinRequirements();
  {
    std::lock_guard<std::mutex> lock(runner_mutex_);
    scan_node_output_types_ = converter.scanNodeOutputTypes();
  }
  if (cancelled_.load()) return nullptr;
  auto runnerConfig = makeRunnerConfig(config_, converter, execution->spillPolicy);
  // One attested source page has one output artifact sink. Never let
  // unrelated drivers publish competing partial witnesses for that page.
  if (execution->artifactContext->generated_ann_consumption) runnerConfig.max_drivers = 1;
  runnerConfig.read_budget = execution->artifactContext->read_budget;
  if (std::any_of(config_.splits.begin(), config_.splits.end(),
          [](const auto& split) { return static_cast<bool>(split.selected_lance); })) {
    if (config_.deadline_epoch_ms <= 0 || config_.resource_limit.max_object_store_read_bytes <= 0 ||
        config_.resource_limit.max_memory_bytes <= 0) {
      throw std::invalid_argument("Qualified selected Lance task requires its original bounded resources");
    }
    runnerConfig.selected_lance_task = std::make_shared<lance::SelectedLanceTaskFactory>(
        execution->artifactContext->read_budget, config_.tenant_id,
        static_cast<uint64_t>(config_.deadline_epoch_ms), config_.resource_limit.max_memory_bytes,
        static_cast<uint32_t>(runnerConfig.max_drivers));
    // No speculative extra cursors beyond the original admitted driver grant.
    runnerConfig.max_split_preload_per_driver = 0;
  }
  execution->runner = std::make_shared<velox::VeloxTaskRunner>(
      runnerConfig, plan,
      output_queue_, shuffle_queue_,
      converter.scanNodeSplitOverrides());
  return execution;
}

bool PlanExecutionDriver::publishRunner(const std::shared_ptr<Execution>& execution) {
  for (const auto& binding : config_.initial_runtime_filters) {
    injectDynamicFilter(binding);
  }
  std::vector<PendingDynamicFilter> filters;
  {
    std::lock_guard<std::mutex> lock(runner_mutex_);
    active_runner_ = execution->runner;
    filters.swap(pending_dynamic_filters_);
  }
  for (auto& filter : filters) applyDynamicFilter(execution->runner, std::move(filter));
  if (!cancelled_.load()) return true;
  execution->runner->cancel();
  std::lock_guard<std::mutex> lock(runner_mutex_);
  active_runner_.reset();
  return false;
}

void PlanExecutionDriver::startOutputDrains(const std::shared_ptr<Execution>& execution) {
  if (config_.shuffle_egress) {
    execution->shuffleDrain = std::make_unique<std::thread>([this, execution] {
      try {
        drainShuffleToEgress(shuffle_queue_, config_);
      } catch (...) {
        execution->shuffleFailure = std::current_exception();
        config_.shuffle_egress->onTaskAborted(
            config_.query_id, config_.task_id, "Native external shuffle drain failed");
        execution->runner->cancel();
      }
    });
  }
  if (!config_.write_config.target_table.empty()) {
    execution->writeDrain = std::make_unique<std::thread>([this, execution] {
      try {
        drainWriteOutput(execution);
      } catch (const std::exception& failure) {
        execution->writeFailure = failure.what();
        execution->runner->cancel();
        if (output_queue_) output_queue_->close();
      } catch (...) {
        execution->writeFailure = "Unknown Native write drain failure";
        execution->runner->cancel();
        if (output_queue_) output_queue_->close();
      }
    });
  }
}

void PlanExecutionDriver::drainWriteOutput(const std::shared_ptr<Execution>& execution) {
  const auto& runner = execution->runner;
  if (!runner->veloxTask()) throw std::runtime_error("Write sink has no actual producer Task");
  auto pool = runner->veloxTask()->pool()->addLeafChild("write-drain-" + config_.task_id);
  if (config_.write_config.physical_output) {
    drainOutputToPhysicalWriter(output_queue_, config_, execution->writeOutputType,
        pool, execution->spillPolicy, write_producer_outcome_,
        PhysicalWriterOwner{metrics_, physical_writer_});
  } else if (config_.write_config.lance_output && config_.write_config.lance_output->ordinary_file) {
    drainOutputToOrdinaryLance(output_queue_, config_, execution->writeOutputType, pool,
        execution->spillPolicy, execution->artifactContext->read_budget, write_producer_outcome_, ordinary_writer_);
  } else if (config_.write_config.lance_output && config_.write_config.lance_output->original_input) {
    drainOutputToRetainedLanceInput(output_queue_, config_, execution->writeOutputType,
        pool, execution->spillPolicy, write_producer_outcome_);
  } else if (config_.write_config.file_format == split::FileFormatType::LANCE) {
    drainOutputToLance(output_queue_, config_.write_config, config_.task_id,
        config_.tenant_id, execution->writeOutputType, pool,
        write_producer_outcome_, dataset_writer_);
  } else {
    auto digest = drainOutputToWriter(output_queue_, config_.write_config, config_.task_id,
        execution->writeOutputType,
        pool, write_producer_outcome_);
    std::lock_guard<std::mutex> lock(runner_mutex_);
    write_output_metadata_digest_ = std::move(digest);
  }
}

std::optional<std::string> PlanExecutionDriver::writeOutputMetadataDigest() const {
  std::lock_guard<std::mutex> lock(runner_mutex_);
  return write_output_metadata_digest_;
}

bool PlanExecutionDriver::dispatchExecution(
    const std::shared_ptr<Execution>& execution, const std::function<void()>& on_result_ready) {
  // Velox requires an empty task pool while initializing its drivers. Start
  // them before the write drain can allocate from a child of that pool.
  auto taskCompletion = execution->runner->startAsync(on_result_ready);
  startOutputDrains(execution);
  auto executor = jni::NativeEngineLifecycle::instance().executor();
  if (!executor) {
    completeExecution(execution, std::move(taskCompletion).get());
    return false;
  }
  std::move(taskCompletion).via(executor.get()).thenTry(
      [this, execution](folly::Try<bool>&& outcome) {
        auto completion = folly::makeGuard([this] { signalCompletion(); });
        try {
          completeExecution(execution, outcome.value());
        } catch (...) {
          auto failure = std::current_exception();
          const auto cleanupErrors = stopExecution(execution);
          reportExecutionFailure(failure, "Post-completion failed", cleanupErrors);
        }
      });
  return true;
}

std::string PlanExecutionDriver::stopExecution(const std::shared_ptr<Execution>& execution) {
  std::string errors;
  const auto attempt = [&errors](auto&& cleanup) {
    try {
      cleanup();
    } catch (const std::exception& failure) {
      errors += "; cleanup: " + std::string(failure.what());
    } catch (...) {
      errors += "; cleanup: unknown error";
    }
  };
  if (cancelled_.load()) markWriteProducerCancelled(write_producer_outcome_);
  else markWriteProducerFailed(write_producer_outcome_);
  if (shuffle_queue_) attempt([this] { shuffle_queue_->abort(); });
  if (output_queue_) attempt([this] { output_queue_->close(); });
  if (!execution) return errors;
  if (execution->runner) attempt([&] { execution->runner->cancel(); });
  if (execution->shuffleDrain && execution->shuffleDrain->joinable()) {
    attempt([&] { execution->shuffleDrain->join(); });
  }
  if (execution->writeDrain && execution->writeDrain->joinable()) {
    attempt([&] { execution->writeDrain->join(); });
  }
  return errors;
}

void PlanExecutionDriver::reportExecutionFailure(std::exception_ptr failure,
                                                const char* context,
                                                const std::string& cleanupErrors) {
  std::string detail;
  try {
    std::rethrow_exception(failure);
  } catch (const NativeUnsupportedFeatureException& unsupported) {
    detail = unsupported.what();
    PANGROVA_LOG_ERROR << "native_unsupported_feature trace_id=" << config_.trace_id
                      << " query_id=" << config_.query_id << " task_id=" << config_.task_id
                      << " feature_name=" << unsupported.featureName()
                      << " connector_type=" << unsupported.connectorType()
                      << " split_id=" << unsupported.splitId();
  } catch (const std::exception& error) {
    detail = error.what();
  } catch (...) {
    detail = "unknown error";
  }
  const std::string message = std::string(context) + ": " + detail + cleanupErrors;
  PANGROVA_LOG_ERROR << "native_execution_failure trace_id=" << config_.trace_id
                    << " query_id=" << config_.query_id << " task_id=" << config_.task_id
                    << " error_detail=" << message;
  if (cancelled_.load()) lifecycle_.appendError(message);
  else notifyFailure(message);
}

}  // namespace pangrova::executor
