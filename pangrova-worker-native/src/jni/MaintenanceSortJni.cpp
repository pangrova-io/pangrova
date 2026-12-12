#include <jni.h>

#include <arrow/c/bridge.h>
#include <arrow/util/byte_size.h>

#include <cctype>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "engine/columnar/ArrowCData.h"
#include "engine/columnar/CanonicalArrowValidation.h"
#include "engine/columnar/OwnedArrowImport.h"
#include "engine/velox/runner/MaintenanceSortExecution.h"
#include "engine/observability/PangrovaLog.h"
#include "engine/velox/serde/CanonicalArrowBatchBridge.h"
#include "engine/velox/serde/CanonicalArrowSchema.h"
#include "jni/JniAttachedEnv.h"
#include "jni/JniEntryPoints.h"
#include "pangrova/protocol/v2/task.pb.h"
#include "velox/expression/FunctionRegistrySnapshot.h"
#include "velox/vector/arrow/Bridge.h"

namespace pangrova::jni {
namespace {

template <typename T>
jlong address(T* pointer) {
  return static_cast<jlong>(reinterpret_cast<intptr_t>(pointer));
}

void require(bool valid) {
  if (!valid) throw std::invalid_argument("Invalid original Native maintenance sort scope");
}

void requireCallback(JNIEnv* env) {
  if (env->ExceptionCheck()) {
    env->ExceptionClear();
    throw std::runtime_error("Original Worker maintenance sort callback failed");
  }
}

std::string bytes(JNIEnv* env, jbyteArray array) {
  require(array != nullptr);
  const auto size = env->GetArrayLength(array);
  require(size > 0);
  std::string result(size, '\0');
  env->GetByteArrayRegion(array, 0, size, reinterpret_cast<jbyte*>(result.data()));
  if (env->ExceptionCheck()) throw std::runtime_error("Native maintenance sort metadata is unavailable");
  return result;
}

std::vector<jint> integers(JNIEnv* env, jintArray array) {
  require(array != nullptr);
  const auto size = env->GetArrayLength(array);
  require(size > 0);
  std::vector<jint> result(size);
  env->GetIntArrayRegion(array, 0, size, result.data());
  if (env->ExceptionCheck()) throw std::runtime_error("Native maintenance sort keys are unavailable");
  return result;
}

// Read the existing shared Java resource/layout records once at child creation.
// No opaque array of resource fields or second grant is introduced.
class JavaRecordNumbers {
 public:
  JavaRecordNumbers(JNIEnv* env, jobject record) : env_(env), record_(record) {
    require(record_ != nullptr);
    type_ = env_->GetObjectClass(record_);
    requireCallback(env_);
    require(type_ != nullptr);
  }

  jlong longValue(const char* name) const {
    auto method = env_->GetMethodID(type_, name, "()J");
    requireCallback(env_);
    require(method != nullptr);
    auto value = env_->CallLongMethod(record_, method);
    requireCallback(env_);
    return value;
  }

  jint intValue(const char* name) const {
    auto method = env_->GetMethodID(type_, name, "()I");
    requireCallback(env_);
    require(method != nullptr);
    auto value = env_->CallIntMethod(record_, method);
    requireCallback(env_);
    return value;
  }

 private:
  JNIEnv* env_;
  jobject record_;
  jclass type_ = nullptr;
};

bool uuid(const std::string& value) {
  if (value.size() != 36) return false;
  for (size_t i = 0; i < value.size(); ++i) {
    const bool separator = i == 8 || i == 13 || i == 18 || i == 23;
    if (separator ? value[i] != '-' : !std::isxdigit(static_cast<unsigned char>(value[i]))) return false;
  }
  return true;
}

// Only the original scoped Worker retains this Native callback and its C Data
// buffers. The owner releases its Java reference after Velox fully joins.
class SortCallbacks {
 public:
  SortCallbacks(JNIEnv* env, jobject callbacks, std::shared_ptr<arrow::Schema> schema, int64_t maxBytes)
      : vm_(globalJavaVM()), schema_(std::move(schema)), max_bytes_(maxBytes) {
    require(vm_ && callbacks && schema_);
    JniLocalFrameGuard frame(env, 4);
    require(frame.valid());
    auto type = env->GetObjectClass(callbacks);
    requireCallback(env);
    require(type != nullptr);
    const auto method = [&](const char* name, const char* signature) {
      auto result = env->GetMethodID(type, name, signature);
      requireCallback(env);
      require(result != nullptr);
      return result;
    };
    next_ = method("next", "(JJ)Z");
    output_ = method("output", "(JJ)V");
    active_ = method("requireActive", "()V");
    callbacks_ = env->NewGlobalRef(callbacks);
    require(callbacks_ != nullptr);
  }

  ~SortCallbacks() {
    if (!callbacks_) return;
    JniAttachedEnv thread(vm_);
    if (auto* env = thread.get()) env->DeleteGlobalRef(callbacks_);
  }
  SortCallbacks(const SortCallbacks&) = delete;
  SortCallbacks& operator=(const SortCallbacks&) = delete;

  std::shared_ptr<arrow::RecordBatch> next(arrow::MemoryPool* pool) {
    JniAttachedEnv thread(vm_);
    auto* env = thread.get();
    require(env != nullptr);
    // The Java producer may retain the original host buffers in exported C
    // Data. They are copied into the actual native operator pool and released
    // while this attached call is still alive, before another host batch.
    columnar::ArrowCData data;
    const bool available = env->CallBooleanMethod(callbacks_, next_, address(&data.array), address(&data.schema))
        == JNI_TRUE;
    requireCallback(env);
    if (!available) {
      require(!data.array.release && !data.schema.release);
      return nullptr;
    }
    auto result = columnar::copyImportedArrowBatch(data, pool, max_bytes_);
    if (!result.ok()) throw std::runtime_error("Native maintenance sort could not own its typed input batch");
    return *result;
  }

  void output(const facebook::velox::RowVectorPtr& vector) {
    JniAttachedEnv thread(vm_);
    auto* env = thread.get();
    require(env != nullptr);
    auto batch = velox::exportArrowRecordBatch(vector, vector->pool());
    auto bound = velox::bindCanonicalArrowSchema(batch, schema_);
    const auto bytes = arrow::util::TotalBufferSize(*bound);
    if (bytes < 0 || bytes > max_bytes_ || !columnar::validateCanonicalArrowBatch(*bound, *schema_).ok()) {
      throw std::runtime_error("Native maintenance sort output differs from its original typed bound");
    }
    columnar::ArrowCData data;
    auto exported = arrow::ExportRecordBatch(*bound, &data.array, &data.schema);
    if (!exported.ok()) throw std::runtime_error("Native maintenance sort output export failed");
    env->CallVoidMethod(callbacks_, output_, address(&data.array), address(&data.schema));
    requireCallback(env);
  }

  void requireActive() {
    JniAttachedEnv thread(vm_);
    auto* env = thread.get();
    require(env != nullptr);
    env->CallVoidMethod(callbacks_, active_);
    requireCallback(env);
  }

 private:
  JavaVM* vm_;
  std::shared_ptr<arrow::Schema> schema_;
  int64_t max_bytes_;
  jobject callbacks_ = nullptr;
  jmethodID next_ = nullptr;
  jmethodID output_ = nullptr;
  jmethodID active_ = nullptr;
};

struct SortOwner {
  SortOwner(std::shared_ptr<SortCallbacks> callbacks, velox::VeloxTaskRunnerConfig config,
      velox::MaintenanceSortInputSpec input, const std::vector<velox::MaintenanceSortKey>& keys)
      : callbacks(std::move(callbacks)), execution(std::move(config), std::move(input), keys) {}
  std::shared_ptr<SortCallbacks> callbacks;
  velox::MaintenanceSortExecution execution;
};

// Not a task registry or a scheduler: the private Java original resource
// owner keeps this single child pointer until actual deletion succeeds.
SortOwner& owner(jlong handle) {
  require(handle != 0);
  return *reinterpret_cast<SortOwner*>(static_cast<intptr_t>(handle));
}

void throwFailure(JNIEnv* env, const char* message) {
  if (!env->ExceptionCheck()) throwJniCallException(env, message);
}
}  // namespace
}  // namespace pangrova::jni

extern "C" {

JNIEXPORT jlong JNICALL
Java_org_pangrova_worker_maintenance_WorkerCompactionNativeResources_nativeCreateSort0(
    JNIEnv* env, jclass, jbyteArray original, jlong schemaAddress, jbyteArray spillDirectory,
    jobject budgetRecord, jobject layoutRecord, jintArray keyOrdinals, jintArray directions, jobject callbacks) {
  using namespace pangrova;
  using namespace pangrova::jni;
  try {
    JniLocalFrameGuard frame(env, 8);
    require(frame.valid());
    JavaRecordNumbers budget(env, budgetRecord);
    JavaRecordNumbers layout(env, layoutRecord);
    const auto hostBytes = budget.longValue("hostArrowBytes");
    const auto veloxBytes = budget.longValue("veloxMemoryBytes");
    const auto sdkSpoolBytes = budget.longValue("sdkSpoolBytes");
    const auto veloxSpillBytes = budget.longValue("veloxSpillBytes");
    const auto drivers = budget.intValue("driverSlots");
    const auto expectedRows = layout.longValue("expectedRows");
    const auto maxBatchRows = layout.intValue("maxBatchRows");
    const auto maxBatchBytes = layout.longValue("maxBatchBytes");
    const auto stableOrdinal = layout.intValue("stableOrdinal");
    protocol::v2::TaskRequest request;
    require(request.ParseFromString(bytes(env, original))
        && request.task_kind() == protocol::v2::TASK_KIND_COMPACT_STAGE
        && request.has_attempt() && request.has_compaction_stage() && request.has_resource_grant()
        && request.has_security() && request.deadline_epoch_ms() > 0);
    const auto& grant = request.resource_grant();
    const auto& attempt = request.compaction_stage().group_attempt_id();
    require(uuid(attempt) && !request.attempt().query_or_job_id().empty()
        && hostBytes > 0 && veloxBytes > 0 && sdkSpoolBytes >= 0 && veloxSpillBytes > 0
        && drivers > 0 && expectedRows >= 0 && maxBatchRows > 0 && maxBatchBytes > 0
        && maxBatchBytes <= hostBytes && maxBatchBytes <= veloxBytes && schemaAddress != 0);
    const auto host = static_cast<uint64_t>(hostBytes);
    const auto native = static_cast<uint64_t>(veloxBytes);
    const auto spool = static_cast<uint64_t>(sdkSpoolBytes);
    const auto spill = static_cast<uint64_t>(veloxSpillBytes);
    require(host <= grant.native_memory_bytes() && native <= grant.native_memory_bytes() - host
        && spool <= grant.spill_bytes() && spill <= grant.spill_bytes() - spool
        && static_cast<uint32_t>(drivers) <= grant.cpu_slots());
    auto* originalSchema = reinterpret_cast<ArrowSchema*>(static_cast<intptr_t>(schemaAddress));
    auto type = std::dynamic_pointer_cast<const facebook::velox::RowType>(
        facebook::velox::importFromArrow(*originalSchema));
    auto schema = arrow::ImportSchema(originalSchema);
    require(type && schema.ok());
    auto ordinals = integers(env, keyOrdinals);
    auto orders = integers(env, directions);
    require(ordinals.size() == orders.size());
    std::vector<velox::MaintenanceSortKey> keys;
    for (size_t i = 0; i < ordinals.size(); ++i) {
      require(ordinals[i] >= 0 && orders[i] >= 0 && orders[i] <= 3);
      keys.push_back({static_cast<uint32_t>(ordinals[i]), (orders[i] & 1) != 0, (orders[i] & 2) != 0});
    }
    auto ownerCallbacks = std::make_shared<SortCallbacks>(env, callbacks, *schema, maxBatchBytes);
    velox::MaintenanceSortInputSpec input;
    input.schema = *schema;
    input.row_type = std::move(type);
    input.expected_rows = expectedRows;
    input.max_batch_rows = maxBatchRows;
    input.max_batch_bytes = maxBatchBytes;
    input.stable_ordinal = stableOrdinal;
    input.next = [ownerCallbacks](arrow::MemoryPool* pool) { return ownerCallbacks->next(pool); };
    input.require_active = [ownerCallbacks] { ownerCallbacks->requireActive(); };
    velox::VeloxTaskRunnerConfig config;
    config.function_registry = facebook::velox::exec::FunctionRegistrySnapshot::capture();
    config.query_id = request.attempt().query_or_job_id();
    config.task_id = "maintenance-sort-" + attempt;
    config.tenant_id = request.security().tenant_id();
    config.principal = request.security().principal();
    config.deadline_epoch_ms = request.deadline_epoch_ms();
    config.max_memory_bytes = veloxBytes;
    config.max_drivers = drivers;
    config.spill_enabled = true;
    config.spill_directory = bytes(env, spillDirectory);
    config.max_spill_bytes = veloxSpillBytes;
    require(config.spill_directory.find('\0') == std::string::npos);
    auto scope = std::make_unique<SortOwner>(std::move(ownerCallbacks), std::move(config), std::move(input), keys);
    return address(scope.release());
  } catch (const std::exception& failure) {
    throwFailure(env, failure.what());
  } catch (...) {
    throwFailure(env, "Native maintenance sort scope creation failed");
  }
  return 0;
}

JNIEXPORT jbyteArray JNICALL
Java_org_pangrova_worker_maintenance_WorkerCompactionNativeResources_nativeRunSort0(
    JNIEnv* env, jclass, jlong handle) {
  using namespace pangrova::jni;
  try {
    auto& scope = owner(handle);
    scope.execution.run([&](const facebook::velox::RowVectorPtr& output) { scope.callbacks->output(output); });
    try {
      const auto stats = scope.execution.statistics();
      PANGROVA_LOG_INFO << "event=maintenance_native_sort_metrics task_id=" << stats.task_id
          << " spill_bytes=" << stats.native.spill_bytes() << " spill_runs=" << stats.spill_runs
          << " task_peak_bytes=" << stats.task_peak_bytes;
      const auto bytes = stats.native.SerializeAsString();
      const auto result = env->NewByteArray(static_cast<jsize>(bytes.size()));
      if (result && !bytes.empty()) {
        env->SetByteArrayRegion(result, 0, static_cast<jsize>(bytes.size()),
            reinterpret_cast<const jbyte*>(bytes.data()));
      }
      return result;
    } catch (const std::exception& failure) {
      PANGROVA_LOG(WARNING) << "event=maintenance_native_sort_metrics_unavailable " << failure.what();
      return env->NewByteArray(0);
    }
  } catch (const std::exception& failure) {
    throwFailure(env, failure.what());
  } catch (...) {
    throwFailure(env, "Native maintenance sort execution failed");
  }
  return nullptr;
}

JNIEXPORT void JNICALL
Java_org_pangrova_worker_maintenance_WorkerCompactionNativeResources_nativeCloseSort0(
    JNIEnv* env, jclass, jlong handle) {
  using namespace pangrova::jni;
  try {
    auto& scope = owner(handle);
    // A failed actual join leaves the original pointer/owner unchanged for retry.
    scope.execution.close();
    delete &scope;
  } catch (const std::exception& failure) {
    throwFailure(env, failure.what());
  } catch (...) {
    throwFailure(env, "Native maintenance sort has not joined");
  }
}

}  // extern "C"
