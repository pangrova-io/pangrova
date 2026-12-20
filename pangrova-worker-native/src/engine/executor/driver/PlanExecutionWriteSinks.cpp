#include "engine/executor/driver/PlanExecutionWriteSinks.h"

#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/FileContentIdentity.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <filesystem>
#include <limits>
#include <stdexcept>
#include <unordered_set>
#include <openssl/evp.h>
#include <arrow/c/bridge.h>
#include <folly/ScopeGuard.h>
#include <arrow/record_batch.h>
#include <arrow/type.h>
#include <velox/vector/DecodedVector.h>
#include <velox/vector/LazyVector.h>

#include "engine/columnar/CanonicalBatchStream.h"
#include "engine/executor/driver/PlanExecutionDriver.h"
#include "engine/executor/driver/TaskExecutor.h"
#include "engine/executor/NativeUnsupportedFeatureException.h"
#include "jni/callback/GlobalWriterRegistry.h"
#include "jni/JniEntryPoints.h"
#include "jni/RuntimeInitializer.h"
#include "lance/LanceBatchWriter.h"
#include "lance/LanceDatasetPublication.h"
#include "lance/LanceOrdinaryFileStage.h"
#include "lance/LanceOrdinaryNestedProjection.h"
#include "lance/LanceOrdinaryVectorProjection.h"
#include "engine/memory/ColumnarMemoryPool.h"
#include "lance/LanceOrdinaryAcceptedManifest.h"
#include "lance/LanceOrdinaryFileDelivery.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "lance/LanceBlobInputWriter.h"
#include "lance/LanceBlobInputLimits.h"
#include "lance/LanceBlobInputRetention.h"
#include "lance/LanceBlobStageTransfer.h"
#include "lance/LancePhysicalBatchWriter.h"
#include "engine/observability/PangrovaLog.h"
#include "engine/shuffle/ShuffleEgressExecutor.h"
#include "engine/shuffle/ShuffleEgressPump.h"
#include "engine/write/NativeWriteExecutor.h"
#include "engine/write/WriteArrowExport.h"
#include "engine/write/WriteBatchStream.h"

namespace pangrova::executor {
namespace {

// Maps write_mode string from WriteConfig to WriteDescriptor int32_t.
// 0=INSERT, 1=OVERWRITE (copy-on-write), 2=DELETE, 3=MERGE typed actions.
int32_t mapWriteMode(const std::string& mode) {
  if (mode == "DELETE") return 2;
  if (mode == "MERGE") return 3;
  if (mode == "UPDATE" || mode == "OVERWRITE") return 1;
  if (mode == "INSERT" || mode == "APPEND") return 0;
  throw std::invalid_argument("Unsupported write mode: " + mode);
}

std::string writeFileFormatName(split::FileFormatType format) {
  switch (format) {
    case split::FileFormatType::PARQUET:
      return "PARQUET";
    case split::FileFormatType::ORC:
      return "ORC";
    case split::FileFormatType::LANCE:
      return "LANCE";
    case split::FileFormatType::METADATA_JSON:
      throw std::invalid_argument("Metadata JSON is read-only and cannot be a write format");
    case split::FileFormatType::METADATA_DIRECTORY:
      throw std::invalid_argument("Metadata directory is read-only and cannot be a write format");
    case split::FileFormatType::METADATA_AVRO:
      throw std::invalid_argument("Metadata Avro is read-only and cannot be a write format");
  }
  throw std::invalid_argument("Unsupported write file format");
}

void addWriteFormatProperties(
    const WriteConfigInfo& config,
    write::WriteDescriptor& descriptor) {
  if (config.target_file_size < 0) {
    throw std::invalid_argument("Write target file size must be non-negative");
  }
  const auto format = writeFileFormatName(config.file_format);
  if (config.file_format == split::FileFormatType::LANCE) {
    throw NativeUnsupportedFeatureException(
        "write_format:lance", "lance",
        "Native Lance writes require an allocated output URI and external-file "
        "commit metadata contract");
  }
  descriptor.properties.emplace_back("fileFormat", format);
  descriptor.properties.emplace_back(
      "targetFileSizeBytes", std::to_string(config.target_file_size));
}

void addStaticPartitionProperties(
    const std::vector<std::string>& partition_spec,
    write::WriteDescriptor& descriptor) {
  std::unordered_set<std::string> names;
  for (const auto& binding : partition_spec) {
    const auto equals = binding.find('=');
    if (equals == std::string::npos || equals == 0) {
      throw std::invalid_argument(
          "Static partition binding must be name=value: " + binding);
    }
    const auto name = binding.substr(0, equals);
    if (!names.emplace(name).second) {
      throw std::invalid_argument("Duplicate static partition key: " + name);
    }
    descriptor.properties.emplace_back(
        "staticPartition." + name, binding.substr(equals + 1));
  }
}

// Acquires JNIEnv for the current thread, attaching if needed.
// Returns {env, should_detach}. Caller must detach if should_detach is true.
std::pair<JNIEnv*, bool> acquireJniEnv() {
  JavaVM* vm = pangrova::jni::globalJavaVM();
  if (!vm) {
    throw std::runtime_error("drainOutputToWriter: no JavaVM available");
  }
  JNIEnv* env = nullptr;
  bool attached = false;
  jint result = vm->GetEnv(reinterpret_cast<void**>(&env), JNI_VERSION_1_8);
  if (result == JNI_EDETACHED) {
    if (vm->AttachCurrentThread(reinterpret_cast<void**>(&env), nullptr) != JNI_OK) {
      throw std::runtime_error("drainOutputToWriter: AttachCurrentThread failed");
    }
    attached = true;
  } else if (result != JNI_OK || env == nullptr) {
    throw std::runtime_error("Write sink could not acquire its attached JNIEnv");
  }
  return {env, attached};
}

// RAII guard to detach JNI thread on scope exit.
struct JniDetachGuard {
  JavaVM* vm;
  bool should_detach;
  ~JniDetachGuard() { if (should_detach && vm) vm->DetachCurrentThread(); }
};

// The Task keeps the writer on any failed drain. Preserve both operation and
// cleanup diagnostics, but never mistake destructor completion for SDK join.
template <typename Writer>
void closeSinkAfterOperation(Writer& writer, std::exception_ptr operationFailure,
                            const char* sinkName) {
  try {
    writer.close();
  } catch (const std::exception& cleanupFailure) {
    if (operationFailure) {
      try {
        std::rethrow_exception(operationFailure);
      } catch (const std::exception& original) {
        throw std::runtime_error(std::string(original.what()) + "; " + sinkName +
                                 " cleanup: " + cleanupFailure.what());
      }
    }
    throw;
  }
  if (operationFailure) std::rethrow_exception(operationFailure);
}

// Drains the OutputQueue and writes all batches to Java via NativeWriteExecutor.
// Called after Velox plan execution completes for WRITE tasks.
//
// Logging policy:
//   - Per-batch detail → DEBUG (VLOG(1)), never contains row data (PII risk)
//   - Aggregate progress → INFO every kDrainLogBatchInterval batches
//   - State changes (start/commit/finish) → INFO
constexpr int kDrainLogBatchInterval = 1000;

write::WriteDescriptor makeWriteDescriptor(const WriteConfigInfo& config,
                                           const std::string& taskId) {
  // Target identity comes from the task-bound output handle in the JVM. The
  // display target must never be reparsed or used to choose connector resources.
  write::WriteDescriptor descriptor;
  descriptor.writeMode = mapWriteMode(config.write_mode);
  descriptor.properties.emplace_back("taskId", taskId);
  addStaticPartitionProperties(config.partition_spec, descriptor);
  addWriteFormatProperties(config, descriptor);
  return descriptor;
}

std::shared_ptr<arrow::RecordBatch> exportWriteBatch(
    const facebook::velox::RowVectorPtr& batch,
    facebook::velox::memory::MemoryPool* pool) {
  facebook::velox::LazyVector::ensureLoadedRows(
      batch, facebook::velox::SelectivityVector(batch->size()));
  columnar::ArrowCData data;
  write::exportWriteArrowCData(batch, pool, data);
  auto imported = arrow::ImportRecordBatch(&data.array, &data.schema);
  if (!imported.ok()) {
    throw std::runtime_error("Write Arrow import failed: " + imported.status().ToString());
  }
  return *imported;
}

// One Java session consumes the same canonical Arrow stream codec as results and
// shuffle. Allocations are owned by the actual task pool throughout the upcall.
class JavaWriteSession {
 public:
  JavaWriteSession(JNIEnv* env, jobject writer, const WriteConfigInfo& config,
                   std::string taskId, facebook::velox::RowTypePtr outputType,
                   std::shared_ptr<facebook::velox::memory::MemoryPool> pool)
      : executor_(env, writer), task_id_(std::move(taskId)),
        descriptor_(makeWriteDescriptor(config, task_id_)),
        output_type_(std::move(outputType)),
        pool_(std::make_shared<memory::ColumnarMemoryPool>(std::move(pool))) {
    if (!output_type_) throw std::invalid_argument("Write task requires its plan output schema");
    PANGROVA_LOG_INFO << "drain_output_start task_id=" << task_id_
                     << " target=" << config.target_table << " pool=valid";
  }

  void append(const facebook::velox::RowVectorPtr& batch) {
    if (!batch || batch->size() == 0) {
      PANGROVA_LOG_DEBUG << "drain_output_empty_batch task_id=" << task_id_;
      return;
    }
    PANGROVA_LOG_DEBUG << "drain_output_batch task_id=" << task_id_
                      << " rows=" << batch->size() << " batch=" << batches_;
    PANGROVA_LOG_DEBUG << "drain_output_schema task_id=" << task_id_
                      << " columns=" << batch->type()->size();
    if (handle_ < 0) begin(batch->type()->asRow());
    PANGROVA_LOG_DEBUG << "drain_output_export task_id=" << task_id_;
    auto record = exportWriteBatch(batch, pool_->source().get());
    if (!schema_) schema_ = record->schema();
    if (!schema_->Equals(*record->schema(), true)) {
      throw std::runtime_error("Write batch changed its declared Arrow schema");
    }
    appendRecord(*record);
  }

  void commit() {
    PANGROVA_LOG_INFO << "drain_output_complete task_id=" << task_id_
                     << " batches=" << batches_ << " total_rows=" << rows_
                     << " total_bytes=" << bytes_;
    if (handle_ < 0) begin(*output_type_);
    PANGROVA_LOG_INFO << "drain_output_commit task_id=" << task_id_;
    auto result = executor_.commitWrite(handle_);
    committed_ = true;
    // The exact SDK output manifest bytes returned by the closed sink are also
    // retained by the Java task's existing result channel. Observe them in the
    // Native producer before its successful terminal report, never regenerate them.
    if (!result.commitMetadata.empty()) {
      std::array<unsigned char, 32> digest{};
      unsigned int length = 0;
      if (EVP_Digest(result.commitMetadata.data(), result.commitMetadata.size(), digest.data(),
                     &length, EVP_sha256(), nullptr) != 1 || length != digest.size()) {
        throw std::runtime_error("Closed Native write metadata digest failed");
      }
      metadata_digest_.emplace(reinterpret_cast<const char*>(digest.data()), digest.size());
    }
    PANGROVA_LOG_INFO << "drain_output_commit_done task_id=" << task_id_;
  }

  const std::optional<std::string>& metadataDigest() const { return metadata_digest_; }

  void abort() {
    if (handle_ < 0 || committed_) return;
    PANGROVA_LOG_WARN << "drain_output_abort task_id=" << task_id_ << " handle=" << handle_;
    executor_.abortWrite(handle_);
    handle_ = -1;
  }

 private:
  void appendRecord(const arrow::RecordBatch& record) {
    auto encoded = write::encodeWriteBatch(record, pool_);
    if (encoded.status().IsCapacityError()) {
      if (record.num_rows() <= 1) {
        throw std::runtime_error("A single write row exceeds the JVM Arrow decode limit");
      }
      // Slice the already exported record. Each successful JNI call completes
      // before encoding the next slice, so encoded buffers never accumulate.
      const auto middle = record.num_rows() / 2;
      appendRecord(*record.Slice(0, middle));
      appendRecord(*record.Slice(middle));
      return;
    }
    if (!encoded.ok()) {
      throw std::runtime_error("Write stream encoding failed: " + encoded.status().ToString());
    }
    const auto& bytes = *encoded;
    PANGROVA_LOG_DEBUG << "drain_output_append task_id=" << task_id_
                      << " bytes=" << bytes->size() << " rows=" << record.num_rows();
    executor_.appendBatchData(handle_, bytes->data(), bytes->size(),
        static_cast<int32_t>(record.num_rows()), static_cast<int32_t>(record.num_columns()));
    rows_ += record.num_rows();
    bytes_ += bytes->size();
    ++batches_;
    if (batches_ % kDrainLogBatchInterval == 0) {
      PANGROVA_LOG_INFO << "drain_output_progress task_id=" << task_id_
                       << " batches=" << batches_ << " total_rows=" << rows_
                       << " total_bytes=" << bytes_;
    }
  }

  void begin(const facebook::velox::RowType& rowType) {
    for (size_t i = 0; i < rowType.size(); ++i) {
      descriptor_.columns.emplace_back(rowType.nameOf(i), rowType.childAt(i)->toString());
    }
    PANGROVA_LOG_INFO << "drain_output_begin_write task_id=" << task_id_
                     << " columns=" << rowType.size();
    handle_ = executor_.beginWrite(descriptor_);
    PANGROVA_LOG_DEBUG << "drain_output_begin_write_done task_id=" << task_id_
                      << " handle=" << handle_;
  }

  write::NativeWriteExecutor executor_;
  std::string task_id_;
  write::WriteDescriptor descriptor_;
  facebook::velox::RowTypePtr output_type_;
  std::shared_ptr<memory::ColumnarMemoryPool> pool_;
  std::shared_ptr<arrow::Schema> schema_;
  int64_t handle_{-1};
  int64_t rows_{0}, bytes_{0};
  int batches_{0};
  bool committed_{false};
  std::optional<std::string> metadata_digest_;
};

}  // namespace

std::optional<std::string> drainOutputToWriter(
    OutputQueue* output_queue,
    const WriteConfigInfo& write_config,
    const std::string& task_id,
    const facebook::velox::RowTypePtr& output_type,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
    const WriteProducerOutcomeRef& producer_outcome) {
  if (task_id.empty() || !output_type || !pool) {
    throw std::invalid_argument("Write task requires its canonical task identity, output schema and actual pool");
  }
  auto lease = jni::GlobalWriterRegistry::instance().writerForTask(task_id);
  if (!lease) throw std::runtime_error("Write task requires registered NativeWriter: task_id=" + task_id);
  auto [env, detach] = acquireJniEnv();
  JniDetachGuard guard{jni::globalJavaVM(), detach};
  JavaWriteSession session(env, lease.get(), write_config, task_id, output_type, std::move(pool));
  std::exception_ptr operationFailure;
  bool finalized = false;
  try {
    finalized = drainWriteOutput(output_queue, producer_outcome, std::chrono::milliseconds(100),
        [&](const facebook::velox::RowVectorPtr& batch) { session.append(batch); },
        [&] { session.commit(); });
  } catch (...) {
    operationFailure = std::current_exception();
  }
  if (!finalized) {
    try {
      session.abort();
    } catch (const std::exception& cleanup) {
      if (operationFailure) {
        try {
          std::rethrow_exception(operationFailure);
        } catch (const std::exception& original) {
          throw std::runtime_error(std::string(original.what()) +
                                   "; Java write cleanup: " + cleanup.what());
        }
      }
      throw;
    }
  }
  if (operationFailure) std::rethrow_exception(operationFailure);
  return finalized ? session.metadataDigest() : std::nullopt;
}

void drainOutputToOrdinaryLance(OutputQueue* queue, const TaskExecutorConfig& task,
    const facebook::velox::RowTypePtr& outputType,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
    const WorkerLocalSpillPolicy& spillPolicy,
    const std::shared_ptr<resource::TaskObjectReadBudget>& readBudget,
    const WriteProducerOutcomeRef& outcome, std::shared_ptr<lance::LanceOrdinaryFileStage>& stageOwner) {
  namespace pb = protocol::v2;
  if (!queue || !outcome || !task.write_config.lance_output || !task.ordinary_file_custody
      || !pool || !outputType || !readBudget || !spillPolicy.enabled || spillPolicy.max_bytes <= 0
      || task.deadline_epoch_ms <= 0 || task.resource_limit.max_memory_bytes <= 0
      || task.resource_limit.max_object_store_read_bytes <= 0
      || task.resource_limit.max_object_store_write_bytes <= 0) {
    throw std::invalid_argument("Ordinary writer requires its original task-local custody and resource grant");
  }
  const auto& output = *task.write_config.lance_output;
  pb::ObjectStoreExecutionBinding storage;
  const bool update = output.operation == pb::LANCE_WRITE_OPERATION_UPDATE;
  const bool mutation = update || output.operation == pb::LANCE_WRITE_OPERATION_MERGE;
  const auto width = output.write_column_names.size();
  if (!output.ordinary_file || !storage.ParseFromString(output.storage_binding)
      || width + (mutation ? 1 : 0) != outputType->size() || stageOwner
      || (mutation && outputType->childAt(width)->kind() != facebook::velox::TypeKind::BIGINT)) {
    throw std::invalid_argument("Original ordinary allocated writer is unavailable");
  }
  // Same task metadata result channel as the established writer; the
  // irreversible object operations below use only the exact task callback.
  auto writer = jni::GlobalWriterRegistry::instance().writerForTask(task.task_id);
  if (!writer) throw std::runtime_error("Original ordinary writer has no task metadata channel");
  auto [env, detach] = acquireJniEnv();
  JniDetachGuard guard{jni::globalJavaVM(), detach};
  write::NativeWriteExecutor channel(env, writer.get());
  auto physicalTypes = outputType->children();
  physicalTypes.resize(width);
  auto type = facebook::velox::ROW(output.write_column_names, std::move(physicalTypes));
  auto empty = std::dynamic_pointer_cast<facebook::velox::RowVector>(
      facebook::velox::BaseVector::create(type, 0, pool.get()));
  columnar::ArrowCData schema;
  write::exportWriteArrowCData(empty, pool.get(), schema);
  const auto& binding = *output.ordinary_file;
  LanceCOrdinaryFileOptions options{};
  options.binding = reinterpret_cast<const uint8_t*>(binding.data());
  options.binding_len = binding.size();
  options.task_attempt = output.task_attempt.data();
  options.task_attempt_len = output.task_attempt.size();
  options.spill_directory = spillPolicy.directory.c_str();
  options.spill_bytes = static_cast<uint64_t>(spillPolicy.max_bytes);
  options.native_memory_bytes = static_cast<uint64_t>(task.resource_limit.max_memory_bytes);
  options.object_read_bytes = static_cast<uint64_t>(task.resource_limit.max_object_store_read_bytes);
  options.object_write_bytes = static_cast<uint64_t>(task.resource_limit.max_object_store_write_bytes);
  options.deadline_epoch_ms = static_cast<uint64_t>(task.deadline_epoch_ms);
  pb::LanceWriteBinding original;
  if (!original.ParseFromString(binding)) throw std::invalid_argument("Malformed original ordinary binding");
  std::string baseManifest;
  if (original.operation() != output.operation) throw std::invalid_argument("Ordinary writer operation changed");
  if (mutation || original.operation() == pb::LANCE_WRITE_OPERATION_APPEND ||
      original.operation() == pb::LANCE_WRITE_OPERATION_OVERWRITE) {
    if (!original.has_base_snapshot() || !original.ordinary_file().has_base_manifest()) {
      throw std::invalid_argument("Ordinary write requires original accepted manifest");
    }
    baseManifest = lance::readOrdinaryAcceptedManifest(original.base_snapshot(),
        original.ordinary_file().base_manifest(), storage, task.tenant_id, readBudget, options.deadline_epoch_ms);
    options.base_manifest = reinterpret_cast<const uint8_t*>(baseManifest.data());
    options.base_manifest_len = baseManifest.size();
  }
  columnar::ArrowCData exact;
  ArrowSchema* selected = &schema.schema;
  std::unique_ptr<lance::LanceOrdinaryVectorProjection> vectorProjection;
  std::shared_ptr<memory::ColumnarMemoryPool> vectorPool;
  // Computed nested ROWs carry ordinal child names in Velox. Preserve the
  // admitted target's DFS layout independently of the batch's internal aliases.
  std::shared_ptr<arrow::Schema> namedSchema;
  if (!output.realtime_event_schema &&
      std::any_of(type->children().begin(), type->children().end(),
          [](const auto& field) {
            auto value = field;
            while (value->isArray()) value = value->childAt(0);
            return value->isRow();
          })) {
    namedSchema = velox::exportArrowRecordBatch(empty, pool.get())->schema();
  }
  if (original.schema_profile() == pb::LANCE_DATASET_SCHEMA_PROFILE_ORDINARY_VECTOR) {
    auto physical = arrow::ImportSchema(&schema.schema);
    if (!physical.ok()) throw std::invalid_argument(physical.status().ToString());
    vectorProjection = std::make_unique<lance::LanceOrdinaryVectorProjection>(*physical,
        lance::LanceOrdinaryVectorProjection::Declarations(original.ordinary_file_vectors().begin(),
            original.ordinary_file_vectors().end()));
    auto exported = arrow::ExportSchema(*vectorProjection->storageSchema(), &exact.schema);
    if (!exported.ok() || lance::LanceDatasetPublication::schemaFingerprint(exact.schema)
            != output.schema_fence_sha256) {
      throw std::invalid_argument("Original ordinary VECTOR physical schema differs from its exact fence");
    }
    vectorPool = std::make_shared<memory::ColumnarMemoryPool>(pool);
    selected = &exact.schema;
  } else if (output.realtime_event_schema) {
    if (original.operation() != pb::LANCE_WRITE_OPERATION_CREATE ||
        lance::LanceDatasetPublication::realtimeEventTableSchema(schema.schema, exact.schema)
            != output.schema_fence_sha256) {
      throw std::invalid_argument("Original realtime CREATE physical schema differs");
    }
    selected = &exact.schema;
  }
  stageOwner = std::make_shared<lance::LanceOrdinaryFileStage>(options, *selected);

  const auto checkpoint = [&] {
    if (outcome->load(std::memory_order_acquire) != WriteProducerOutcome::FINALIZING
        || readBudget->stopped()) {
      throw std::runtime_error("Original ordinary writer no longer owns its finalization");
    }
  };
  uint64_t rows = 0, inputBytes = 0;
  std::vector<uint64_t> updatedIds;
  std::unordered_set<uint64_t> seenIds;
  std::exception_ptr failure;
  try {
    drainWriteOutput(queue, outcome, std::chrono::milliseconds(100),
        [&](const facebook::velox::RowVectorPtr& batch) {
          if (!batch || batch->size() == 0) return;
          if (output.realtime_event_schema) throw std::invalid_argument("Realtime event CREATE must be empty");
          if (!batch->type()->equivalent(*outputType)) {
            throw std::runtime_error("Ordinary writer batch differs from original output schema");
          }
          auto fields = batch->children();
          if (mutation) {
            // The last channel is private identity evidence. Never write it as a user field.
            if (rows + static_cast<uint64_t>(batch->size()) > 4096) {
              throw std::invalid_argument("Stable mutation exceeds its row bound");
            }
            facebook::velox::DecodedVector ids(*fields.back());
            for (facebook::velox::vector_size_t i = 0; i < batch->size(); ++i) {
              if (batch->isNullAt(i)) throw std::invalid_argument("Null mutation row");
              if (ids.isNullAt(i)) {
                if (update) throw std::invalid_argument("UPDATE requires a stable ID for every row");
                continue;
              }
              const auto id = ids.valueAt<int64_t>(i);
              if (id < 0 || updatedIds.size() != rows + static_cast<uint64_t>(i) || !seenIds.insert(id).second) {
                throw std::invalid_argument("Invalid, duplicate or unordered stable mutation ID");
              }
              updatedIds.push_back(id);
            }
            fields.pop_back();
          }
          auto renamed = std::make_shared<facebook::velox::RowVector>(
              pool.get(), type, batch->nulls(), batch->size(), std::move(fields));
          facebook::velox::LazyVector::ensureLoadedRows(renamed,
              facebook::velox::SelectivityVector(renamed->size()));
          columnar::ArrowCData data;
          write::exportWriteArrowCData(renamed, pool.get(), data);
          const auto bytes = static_cast<uint64_t>(renamed->estimateFlatSize());
          if (rows > std::numeric_limits<uint64_t>::max() - static_cast<uint64_t>(renamed->size())
              || inputBytes > std::numeric_limits<uint64_t>::max() - bytes) {
            throw std::overflow_error("Ordinary writer observations exceed their bounds");
          }
          if (namedSchema || vectorProjection) {
            auto raw = arrow::ImportRecordBatch(&data.array, &data.schema);
            if (!raw.ok()) throw std::invalid_argument(raw.status().ToString());
            auto named = namedSchema ? lance::bindOrdinaryNestedProjection(*raw, namedSchema) : *raw;
            if (vectorProjection) {
              auto bound = vectorProjection->bindStorage(named, vectorPool.get(), options.native_memory_bytes);
              if (!bound.ok()) throw std::invalid_argument(bound.status().ToString());
              // Keep the allocator alive for any vector buffers retained by the SDK.
              named = memory::retainColumnarBatch(*bound, vectorPool);
            }
            columnar::ArrowCData transformed;
            auto exported = arrow::ExportRecordBatch(*named, &transformed.array, &transformed.schema);
            if (!exported.ok()) throw std::invalid_argument(exported.ToString());
            stageOwner->write(transformed.array, transformed.schema);
          } else {
            stageOwner->write(data.array, data.schema);
          }
          rows += renamed->size();
          inputBytes += bytes;
        }, [&] {
          auto fragment = lance::deliverOriginalOrdinaryWrite(*stageOwner, binding, storage, task.tenant_id,
              *task.ordinary_file_custody, pool, readBudget, inputBytes, options.object_write_bytes,
              options.deadline_epoch_ms, checkpoint);
          if (fragment.rows_written() != rows) throw std::runtime_error("Ordinary writer row observation differs");
          for (const auto id : updatedIds) fragment.add_updated_row_ids(id);
          // Only complete local retirement plus two verified immutable
          // receipts may leave a normal uncommitted producer result.
          stageOwner->close();
          const auto metadata = fragment.SerializeAsString();
          channel.publishCommitMetadataForTask(task.task_id,
              std::vector<uint8_t>(metadata.begin(), metadata.end()));
        });
  } catch (...) {
    failure = std::current_exception();
  }
  closeSinkAfterOperation(*stageOwner, failure, "Original ordinary Dataset sink");
}

void drainOutputToLance(
    OutputQueue* output_queue,
    const WriteConfigInfo& write_config,
    const std::string& task_id,
    const std::string& tenant_id,
    const facebook::velox::RowTypePtr& output_type,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
    const WriteProducerOutcomeRef& producer_outcome,
    std::shared_ptr<lance::LanceBatchWriter>& task_writer) {
  if (!write_config.lance_output.has_value()) {
    throw std::invalid_argument(
        "Lance write requires a connector-owned output binding");
  }
  if (task_id.empty() || tenant_id.empty() || !output_type || !pool) {
    throw std::invalid_argument(
        "Lance write requires task identity, plan output schema, and memory pool");
  }
  auto writer_lease = jni::GlobalWriterRegistry::instance().writerForTask(task_id);
  if (!writer_lease) {
    throw std::runtime_error(
        "Lance write requires registered NativeWriter metadata channel; task_id=" +
        task_id);
  }
  auto [env, should_detach] = acquireJniEnv();
  JavaVM* vm = nullptr;
  env->GetJavaVM(&vm);
  JniDetachGuard detach_guard{vm, should_detach};
  write::NativeWriteExecutor result_channel(env, writer_lease.get());

  const auto& binding = *write_config.lance_output;
  lance::LanceWriterConfig config;
  config.outputPath = binding.dataset_uri;
  switch (binding.operation) {
    case pangrova::protocol::v2::LANCE_WRITE_OPERATION_CREATE:
      config.operation = lance::LanceWriteOperation::kCreate;
      break;
    case pangrova::protocol::v2::LANCE_WRITE_OPERATION_APPEND:
      config.operation = lance::LanceWriteOperation::kAppend;
      break;
    case pangrova::protocol::v2::LANCE_WRITE_OPERATION_OVERWRITE:
      config.operation = lance::LanceWriteOperation::kOverwrite;
      break;
    default:
      throw std::invalid_argument("Unsupported Lance write operation");
  }
  config.expectedReadVersion = binding.expected_read_version;
  config.realtimeEventSchema = binding.realtime_event_schema;
  config.acceptedBaseSnapshot = binding.accepted_base_snapshot;
  config.storageBinding = binding.storage_binding;
  config.schemaFenceSha256 = binding.schema_fence_sha256;
  config.writeId = binding.write_id;
  config.tenantId = tenant_id;
  config.generation = binding.generation;
  config.transactionStagingPrefix = binding.transaction_staging_prefix;
  config.taskAttempt = binding.task_attempt;

  if (binding.write_column_names.size() != output_type->size()) {
    throw std::invalid_argument("Lance allocation columns differ from plan output width");
  }
  auto dataset_type = facebook::velox::ROW(binding.write_column_names, output_type->children());
  task_writer = std::make_shared<lance::LanceBatchWriter>(pool, dataset_type, config);
  auto writer = task_writer;
  int64_t total_rows = 0;
  std::exception_ptr operation_failure;
  try {
    drainWriteOutput(
      output_queue, producer_outcome, std::chrono::milliseconds(100),
      [&](const facebook::velox::RowVectorPtr& row_vector) {
    if (!row_vector || row_vector->size() == 0) {
      return;
    }
    if (!row_vector->type()->equivalent(*output_type)) {
      throw std::runtime_error(
          "Lance write batch schema differs from plan output schema");
    }
    auto dataset_batch = std::make_shared<facebook::velox::RowVector>(
        pool.get(), dataset_type, row_vector->nulls(), row_vector->size(), row_vector->children());
    writer->writeBatch(dataset_batch);
    total_rows += row_vector->size();
  }, [&] {
    auto metadata = writer->finish();
    if (writer->stats().rowsWritten != total_rows || metadata.empty()) {
      throw std::runtime_error(
          "Lance writer returned inconsistent usage or empty commit metadata");
    }
    result_channel.publishCommitMetadataForTask(task_id, metadata);
    PANGROVA_LOG_INFO << "lance_uncommitted_write_complete task_id=" << task_id
                    << " rows=" << writer->stats().rowsWritten
                    << " bytes=" << writer->stats().bytesWritten
                    << " metadata_bytes=" << metadata.size();
  });
  } catch (...) {
    operation_failure = std::current_exception();
  }
  closeSinkAfterOperation(*writer, operation_failure, "Dataset sink");
}

std::optional<std::vector<resource::TabularRangeFile>> drainOutputToOriginalLanceInput(
    OutputQueue* queue, const WriteProducerOutcomeRef& outcome,
    lance::LanceBlobInputWriter& writer) {
  if (!queue || !outcome) throw std::invalid_argument("Original input requires its actual producer");
  std::optional<std::vector<resource::TabularRangeFile>> result;
  const auto finished = drainWriteOutput(queue, outcome, std::chrono::milliseconds(100),
      [&](const facebook::velox::RowVectorPtr& batch) { writer.writeBatch(batch); },
      [&] { result.emplace(writer.finish()); });
  if (!finished) return std::nullopt;
  return result;
}

void drainOutputToRetainedLanceInput(
    OutputQueue* queue, const TaskExecutorConfig& task,
    const facebook::velox::RowTypePtr& outputType,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
    const WorkerLocalSpillPolicy& spillPolicy,
    const WriteProducerOutcomeRef& outcome) {
  if (!queue || !outcome || !task.write_config.lance_output ||
      !task.write_config.lance_output->original_input || !pool || !outputType) {
    throw std::invalid_argument("Original Arrow producer requires its actual private task host");
  }
  const auto& admission = *task.write_config.lance_output;
  const auto& original = *admission.original_input;
  const auto& input = original.original_input_allocation();
  const auto& issued = original.original_input_task();
  if (!spillPolicy.enabled || spillPolicy.directory.empty() ||
      !std::filesystem::path(spillPolicy.directory).is_absolute() || spillPolicy.max_bytes <= 0 ||
      task.resource_limit.max_object_store_write_bytes <= 0 ||
      input.maximum_total_bytes() > static_cast<uint64_t>(spillPolicy.max_bytes) ||
      input.maximum_total_bytes() > static_cast<uint64_t>(task.resource_limit.max_object_store_write_bytes) ||
      issued.task_attempt().task_id() != task.task_id || admission.storage_binding.empty()) {
    throw std::invalid_argument("Original Arrow producer exceeds its actual Worker grant");
  }
  auto lease = jni::GlobalWriterRegistry::instance().writerForTask(task.task_id);
  if (!lease) throw std::runtime_error("Original Arrow producer requires its task commit metadata channel");
  auto [env, detach] = acquireJniEnv();
  JniDetachGuard guard{jni::globalJavaVM(), detach};
  write::NativeWriteExecutor channel(env, lease.get());
  const auto attempt = std::filesystem::path(original.transaction_staging_prefix()).filename().string();
  if (!attempt.starts_with("attempt-")) throw std::invalid_argument("Original Arrow task has no attempt scope");
  const auto directory = std::filesystem::path(spillPolicy.directory) / ("lance-original-" + attempt);
  std::filesystem::create_directories(directory.parent_path());
  if (!std::filesystem::create_directory(directory)) {
    throw std::runtime_error("Original Arrow attempt already owns private scratch");
  }
  auto cleanup = folly::makeGuard([&] {
    std::error_code error;
    std::filesystem::remove_all(directory, error);
    if (error) PANGROVA_LOG_WARN << "original_arrow_scratch_cleanup_failed task_id=" << task.task_id;
  });
  const auto stopped = [&] {
    const auto state = outcome->load(std::memory_order_acquire);
    const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    return state == WriteProducerOutcome::CANCELLED || state == WriteProducerOutcome::FAILED ||
        (task.deadline_epoch_ms > 0 && now >= task.deadline_epoch_ms);
  };
  auto writer = lance::LanceBlobInputWriter::fromAllocation(pool, outputType, input, original,
      {directory, lance::blob_input::kMaxRows, 64ULL * 1024 * 1024 - 64 * 1024,
       std::min(static_cast<uint64_t>(spillPolicy.max_bytes),
                static_cast<uint64_t>(task.resource_limit.max_object_store_write_bytes)),
       lance::blob_input::kMaxInputs, stopped, admission.retained_file_path});

  // Whole cohort issuance is already durable before this task runs. The
  // original attempt-local owner retains each actual provider ACK before
  // opening another slot, and never retries a START with an unknown result.
  // An unsuccessful task publishes no partial winner; its original journal
  // allocation continues to hold all potentially written object slots.
  std::vector<std::optional<lance::RetainedBlobInputMember>> acknowledgements;
  std::vector<bool> started;
  drainWriteOutput(queue, outcome, std::chrono::milliseconds(100),
      [&](const facebook::velox::RowVectorPtr& batch) { writer->writeBatch(batch); },
      [&] {
        const auto files = writer->finish();
        if (files.size() > static_cast<size_t>(issued.object_uris_size())) {
          throw std::runtime_error("Original Arrow output exceeds its actual issued slots");
        }
        std::vector<lance::OriginalBlobInputTarget> targets;
        targets.reserve(files.size());
        for (size_t ordinal = 0; ordinal < files.size(); ++ordinal) {
          targets.push_back({task.task_id + "-original-arrow-" + std::to_string(ordinal),
              issued.object_uris(static_cast<int>(ordinal))});
        }
        acknowledgements.resize(targets.size());
        started.resize(targets.size(), false);
        auto openOriginalStorage = [&] {
          if (!resource::isQualifiedOssArtifact(issued.storage_authority())) {
            return resource::openScopedArtifactStorage(resource::ArtifactObjectProvider::S3, admission.storage_binding);
          }
          if (targets.empty()) throw std::invalid_argument("Original OSS Blob input has no completed bounded segment");
          resource::FileContentDigest digest;
          digest.append(issued.SerializeAsString());
          const resource::OriginalOssBlobRoute source{original.dataset_uri(), digest.finish().sha256,
              protocol::v2::QualifiedLanceOssBlobWrite::ORIGINAL_INPUT, issued.storage_authority()};
          return resource::openScopedOriginalOssBlobStorage(admission.storage_binding, source, targets.front().uri);
        };
        auto storage = openOriginalStorage();
        std::array<char, 64 * 1024> scratch{};
        const auto requireCurrent = [&] {
          if (stopped() || outcome->load(std::memory_order_acquire) != WriteProducerOutcome::FINALIZING) {
            throw std::runtime_error("Original Arrow producer no longer owns its finalization");
          }
        };
        auto retained = lance::retainOriginalBlobInput(files, targets, *storage, pool.get(),
            input.maximum_rows(), input.maximum_total_bytes(), scratch, requireCurrent,
            [&](uint32_t ordinal) {
              if (ordinal >= started.size() || started[ordinal]) {
                throw std::logic_error("Original Arrow producer slot was already started");
              }
              started[ordinal] = true;
            }, [&](const lance::RetainedBlobInputMember& originalReceipt) {
              const auto ordinal = originalReceipt.ordinal;
              if (ordinal >= started.size() || !started[ordinal] || acknowledgements[ordinal]) {
                throw std::logic_error("Original Arrow producer ACK differs from its issued slot");
              }
              acknowledgements[ordinal].emplace(originalReceipt);
            });
        if (retained.size() != acknowledgements.size() ||
            std::any_of(acknowledgements.begin(), acknowledgements.end(), [](const auto& ack) { return !ack; })) {
          throw std::runtime_error("Original Arrow producer has an incomplete receipt cohort");
        }
        const auto fragment = lance::retainedBlobInputFragment(retained, issued);
        const auto metadata = fragment.SerializeAsString();
        channel.publishCommitMetadataForTask(task.task_id, std::vector<uint8_t>(metadata.begin(), metadata.end()));
        PANGROVA_LOG_INFO << "lance_original_arrow_input_complete task_id=" << task.task_id
                          << " rows=" << fragment.rows_written() << " bytes=" << fragment.input_bytes();
      });
}

void drainOutputToPhysicalWriter(
    OutputQueue* queue, const TaskExecutorConfig& task,
    const facebook::velox::RowTypePtr& outputType,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
    const WorkerLocalSpillPolicy& spillPolicy,
    const WriteProducerOutcomeRef& outcome,
    PhysicalWriterOwner owner) {
  if (!task.write_config.physical_output) {
    throw std::invalid_argument("Physical sink requires its exact admitted binding");
  }
  auto lease = jni::GlobalWriterRegistry::instance().writerForTask(task.task_id);
  if (!lease) throw std::runtime_error("Physical sink requires its task metadata channel");
  auto [env, detach] = acquireJniEnv();
  JniDetachGuard guard{jni::globalJavaVM(), detach};
  write::NativeWriteExecutor channel(env, lease.get());
  const auto& admitted = *task.write_config.physical_output;
  lance::PhysicalWriterConfig config;
  config.binding = admitted.binding;
  config.taskAttempt = admitted.task_attempt;
  config.tenantId = task.tenant_id;
  config.storageBinding = admitted.storage_binding;
  config.spillDirectory = spillPolicy.directory;
  config.maxSpillBytes = static_cast<uint64_t>(std::max<int64_t>(0, spillPolicy.max_bytes));
  config.maxObjectWriteBytes = static_cast<uint64_t>(
      std::max<int64_t>(0, task.resource_limit.max_object_store_write_bytes));
  config.resourceUsagePublisher = [&metrics = owner.metrics](const protocol::v2::ResourceUsage& usage) {
    metrics.observeColumnarConversionCopiedBytes(usage.columnar_conversion_copied_bytes());
  };
  owner.writer = std::make_shared<lance::LancePhysicalBatchWriter>(
      std::move(pool), outputType, std::move(config));
  auto writer = owner.writer;
  std::exception_ptr operation_failure;
  try {
    drainWriteOutput(queue, outcome, std::chrono::milliseconds(100),
      [&](const facebook::velox::RowVectorPtr& batch) {
        if (!batch || batch->size() == 0) return;
        if (!batch->type()->equivalent(*outputType)) {
          throw std::runtime_error("Physical sink batch differs from its actual plan output");
        }
        writer->writeBatch(batch);
      }, [&] {
        const auto fragment = writer->finish();
        if (fragment.empty()) throw std::runtime_error("Physical writer returned empty metadata");
        channel.publishCommitMetadataForTask(task.task_id, fragment);
      });
  } catch (...) {
    operation_failure = std::current_exception();
  }
  closeSinkAfterOperation(*writer, operation_failure, "Physical sink");
}

void drainShuffleToEgress(
    pangrova::shuffle::SerializedShuffleQueue* queue,
    const TaskExecutorConfig& config) {
  if (!queue || !config.shuffle_egress) {
    throw std::logic_error("External shuffle drain is not configured");
  }
  pangrova::shuffle::drainSerializedShuffle(
      queue, config.queue_poll_timeout,
      [&config](int32_t partition_id, int64_t row_count,
                const uint8_t* data, int64_t size) {
        config.shuffle_egress->onPartitionBatch(
            config.query_id, config.task_id, partition_id, row_count,
            data, size);
      });
}


}  // namespace pangrova::executor
