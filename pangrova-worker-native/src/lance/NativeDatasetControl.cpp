#include "lance/NativeDatasetControl.h"

#include <stdexcept>
#include <algorithm>
#include <chrono>
#include <filesystem>
#include <string>
#include <string_view>

#include <arrow/c/abi.h>
#include <arrow/c/bridge.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/writer.h>

#include "engine/memory/ColumnarMemoryPool.h"
#include "engine/resource/FileContentIdentity.h"

#include "engine/velox/type/CanonicalPhysicalTypes.h"
#include "engine/resource/WorkerStorageAuthority.h"
#include "lance/LanceStorageContext.h"
#include "lance/LanceBlobStageOwner.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "lance/LanceDatasetPublication.h"
#include "pangrova/protocol/v2/runtime.pb.h"
#include "engine/velox/memory/VeloxMemoryGovernor.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/arrow/Bridge.h"

namespace pangrova::jni {
namespace {
namespace proto = protocol::v2;
constexpr size_t kMaxMetadataBytes = 16 * 1024 * 1024;

struct SchemaGuard final {
  ArrowSchema schema{};
  ~SchemaGuard() {
    if (schema.release) schema.release(&schema);
  }
};

proto::RuntimeCommandResponse failure(const std::exception& error, bool invalid) {
  proto::RuntimeCommandResponse response;
  auto* detail = response.mutable_error();
  detail->set_error_class(invalid ? proto::ERROR_CLASS_INVALID_REQUEST : proto::ERROR_CLASS_INTERNAL);
  detail->set_code(invalid ? "INVALID_DATASET_CONTROL_REQUEST" : "DATASET_CONTROL_FAILED");
  detail->set_message(error.what());
  detail->set_failed_component("native-dataset-control");
  detail->set_retryable(false);
  return response;
}

template <typename Request>
Request unpack(const proto::RuntimeCommand& command) {
  Request request;
  if (!command.has_payload() || command.payload().value().size() > kMaxMetadataBytes ||
      !command.payload().UnpackTo(&request)) {
    throw std::invalid_argument("Dataset control requires the exact bounded typed command payload");
  }
  return request;
}

template <typename Result>
proto::RuntimeCommandResponse success(const Result& result) {
  proto::RuntimeCommandResponse response;
  response.set_success(true);
  response.mutable_payload()->PackFrom(result);
  if (response.ByteSizeLong() > kMaxMetadataBytes) throw std::invalid_argument("Dataset control response exceeds its canonical envelope bound");
  return response;
}
}  // namespace

proto::RuntimeCommandResponse NativeDatasetControl::schemaFingerprint(
    const proto::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor) {
  try {
    const auto request = unpack<proto::DatasetSchemaFingerprintRequest>(command);
    lance::LanceDatasetPublication::validateSchemaRequest(request);
    lance::LanceStorageContext storage(pangrova::resource::workerLocalStorage(command.worker_local_storage_bindings(),
        request.catalog(), request.security().tenant_id(), ""));
    if (!governor) throw std::runtime_error("Dataset schema fingerprint requires an initialized Native runtime");
    auto pool = governor->veloxMemoryManager()->addLeafPool("dataset-schema-fingerprint");
    const auto type = capability::canonicalPhysicalSchema(request.schema());
    const auto empty = facebook::velox::BaseVector::create(type, 0, pool.get());
    SchemaGuard schema;
    facebook::velox::exportToArrow(empty, schema.schema);
    const auto fingerprint = lance::LanceDatasetPublication::schemaFingerprint(schema.schema);
    proto::DatasetSchemaFingerprintResult result;
    result.mutable_physical_schema_sha256()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
    result.mutable_physical_schema_sha256()->set_digest(fingerprint.data(), fingerprint.size());
    if (request.include_input_arrow_schema()) {
      // Fingerprint has already been computed from this same Native schema.
      // Return only its metadata, using the normal Arrow IPC writer.
      auto imported = arrow::ImportSchema(&schema.schema);
      if (!imported.ok()) throw std::invalid_argument(imported.status().ToString());
      auto arrowPool = std::make_shared<memory::ColumnarMemoryPool>(pool);
      auto sink = arrow::io::BufferOutputStream::Create(1024, arrowPool.get());
      if (!sink.ok()) throw std::runtime_error(sink.status().ToString());
      auto options = arrow::ipc::IpcWriteOptions::Defaults();
      options.memory_pool = arrowPool.get();
      options.use_threads = false;
      auto writer = arrow::ipc::MakeStreamWriter(*sink, *imported, options);
      if (!writer.ok()) throw std::runtime_error(writer.status().ToString());
      const auto close = (*writer)->Close();
      if (!close.ok()) throw std::runtime_error(close.ToString());
      auto bytes = (*sink)->Finish();
      if (!bytes.ok()) throw std::runtime_error(bytes.status().ToString());
      if ((*bytes)->size() <= 0 || static_cast<uint64_t>((*bytes)->size()) > kMaxMetadataBytes) {
        throw std::invalid_argument("Native input Arrow metadata exceeds its response grant");
      }
      const std::string_view ipc(reinterpret_cast<const char*>((*bytes)->data()), (*bytes)->size());
      resource::FileContentDigest digest;
      digest.append(ipc);
      result.set_input_arrow_schema_ipc(ipc.data(), ipc.size());
      result.mutable_input_arrow_schema_sha256()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
      result.mutable_input_arrow_schema_sha256()->set_digest(digest.finish().sha256);
    }
    return success(result);
  } catch (const std::invalid_argument& error) {
    return failure(error, true);
  } catch (const std::exception& error) {
    return failure(error, false);
  }
}

proto::RuntimeCommandResponse NativeDatasetControl::prepareDistributedWrite(const proto::RuntimeCommand& command) {
  try {
    const auto request = unpack<proto::PrepareDistributedWriteRequest>(command);
    const auto storage = pangrova::resource::workerLocalStorage(command.worker_local_storage_bindings(),
        request.output_binding().lance().catalog(), request.security().tenant_id(),
        request.output_binding().lance().dataset_uri());
    return success(lance::LanceDatasetPublication::prepareWrite(request, storage));
  } catch (const std::invalid_argument& error) {
    return failure(error, true);
  } catch (const std::exception& error) {
    return failure(error, false);
  }
}

proto::RuntimeCommandResponse NativeDatasetControl::cleanupObjects(const proto::RuntimeCommand& command) {
  try {
    const auto request = unpack<proto::CleanupSourceObjectsRequest>(command);
    const auto storage = pangrova::resource::workerLocalStorage(command.worker_local_storage_bindings(), request.catalog(),
        request.security().tenant_id(), request.dataset_uri());
    return success(lance::LanceDatasetPublication::cleanupObjects(request, storage));
  } catch (const std::invalid_argument& error) { return failure(error, true); }
    catch (const std::exception& error) { return failure(error, false); }
}

proto::RuntimeCommandResponse NativeDatasetControl::planPartitionRead(const proto::RuntimeCommand& command) {
  try {
    const auto request = unpack<proto::DatasetPlanPartitionReadRequest>(command);
    if (!request.has_manifest_partition() || !request.manifest_partition().has_accepted_snapshot()) {
      throw std::invalid_argument("Partition read planning requires its accepted manifest partition");
    }
    const auto storage = pangrova::resource::workerLocalStorage(command.worker_local_storage_bindings(), request.catalog(),
        request.security().tenant_id(), request.manifest_partition().accepted_snapshot().dataset_uri());
    return success(lance::LanceDatasetPublication::planPartitionRead(request, storage));
  } catch (const std::invalid_argument& error) {
    return failure(error, true);
  } catch (const std::exception& error) {
    return failure(error, false);
  }
}

proto::RuntimeCommandResponse NativeDatasetControl::scanPartitions(const proto::RuntimeCommand& command) {
  try {
    const auto request = unpack<proto::DatasetScanPartitionsRequest>(command);
    const auto storage = pangrova::resource::workerLocalStorage(command.worker_local_storage_bindings(), request.catalog(),
        request.security().tenant_id(), request.dataset_uri());
    return success(lance::LanceDatasetPublication::scanPartitions(request, storage));
  } catch (const std::invalid_argument& error) {
    return failure(error, true);
  } catch (const std::exception& error) {
    return failure(error, false);
  }
}

proto::RuntimeCommandResponse NativeDatasetControl::prepareRowDelete(const proto::RuntimeCommand& command) {
  try {
    const auto request = unpack<proto::PrepareRowDeleteRequest>(command);
    const auto storage = pangrova::resource::workerLocalStorage(command.worker_local_storage_bindings(), request.catalog(),
        request.security().tenant_id(), request.dataset_uri());
    return success(lance::LanceDatasetPublication::prepareRowDelete(request, storage));
  } catch (const std::invalid_argument& error) {
    return failure(error, true);
  } catch (const std::exception& error) {
    return failure(error, false);
  }
}

proto::RuntimeCommandResponse NativeDatasetControl::prepareSchemaEvolution(const proto::RuntimeCommand& command) {
  try {
    const auto request = unpack<proto::PrepareSchemaEvolutionRequest>(command);
    const auto storage = pangrova::resource::workerLocalStorage(command.worker_local_storage_bindings(), request.catalog(),
        request.security().tenant_id(), request.dataset_uri());
    return success(lance::LanceDatasetPublication::prepareSchemaEvolution(request, storage));
  } catch (const std::invalid_argument& error) {
    return failure(error, true);
  } catch (const std::exception& error) {
    return failure(error, false);
  }
}

proto::RuntimeCommandResponse NativeDatasetControl::observeSchemaMutation(const proto::RuntimeCommand& command) {
  try {
    const auto request = unpack<proto::ObserveSchemaMutationRequest>(command);
    if (!request.has_preparation()) throw std::invalid_argument("Mutation observation requires its original preparation");
    const auto& original = request.preparation();
    const auto storage = pangrova::resource::workerLocalStorage(command.worker_local_storage_bindings(), original.catalog(),
        original.security().tenant_id(), original.dataset_uri());
    return success(lance::LanceDatasetPublication::observeSchemaMutation(request, storage));
  } catch (const std::invalid_argument& error) { return failure(error, true); }
    catch (const std::exception& error) { return failure(error, false); }
}

proto::RuntimeCommandResponse NativeDatasetControl::planBlob(const proto::RuntimeCommand& command) {
  try {
    const auto request = unpack<proto::LanceBlobPlanRequest>(command);
    if (!request.has_selection() || !request.selection().has_accepted_snapshot()) {
      throw std::invalid_argument("Blob plan requires its exact accepted selection");
    }
    const auto storage = pangrova::resource::workerLocalStorage(command.worker_local_storage_bindings(), request.catalog(),
        request.security().tenant_id(), request.selection().accepted_snapshot().dataset_uri());
    return success(lance::LanceDatasetPublication::planBlob(request, storage));
  } catch (const std::invalid_argument& error) { return failure(error, true); }
    catch (const std::exception& error) { return failure(error, false); }
}

proto::RuntimeCommandResponse NativeDatasetControl::readBlob(const proto::RuntimeCommand& command) {
  try {
    const auto request = unpack<proto::LanceBlobReadRequest>(command);
    if (!request.has_selection() || !request.selection().has_accepted_snapshot()) {
      throw std::invalid_argument("Blob read requires its exact accepted selection");
    }
    const auto storage = pangrova::resource::workerLocalStorage(command.worker_local_storage_bindings(), request.catalog(),
        request.security().tenant_id(), request.selection().accepted_snapshot().dataset_uri());
    return success(lance::LanceDatasetPublication::readBlob(request, storage));
  } catch (const std::invalid_argument& error) { return failure(error, true); }
    catch (const std::exception& error) { return failure(error, false); }
}

proto::RuntimeCommandResponse NativeDatasetControl::controlBlobStage(
    const proto::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor) {
  try {
    const auto request = unpack<proto::LanceBlobStageControlRequest>(command);
    const auto now = [] {
      return std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::system_clock::now().time_since_epoch()).count();
    };
    const auto type = command.command_type();
    if (request.execution_id().empty() || request.invocation_id().size() != 32 ||
        request.request_sha256().size() != 32 || request.publication_intent_sha256().size() != 32 ||
        request.security().tenant_id().empty() || request.control_epoch() == 0 ||
        !request.has_execution_owner() || request.deadline_epoch_ms() <= static_cast<uint64_t>(now()) ||
        request.has_input() != (type == proto::RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE)) {
      throw std::invalid_argument("Blob stage requires its original issued control request");
    }
    auto& owner = lance::LanceBlobStageOwner::instance();
    const lance::LanceBlobStageInvocation invocation{request.execution_id(), request.invocation_id(),
        request.request_sha256(), request.security().tenant_id(), request.catalog().SerializeAsString()};
    proto::LanceBlobStageControlResult result;
    result.set_invocation_id(request.invocation_id());
    result.set_request_sha256(request.request_sha256());
    std::optional<std::string> inventory;
    switch (type) {
      case proto::RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE: {
        const auto& input = request.input();
        const auto& allocation = input.allocation();
        if (!governor || !governor->spillEnabled() || governor->spillDirectory().empty() ||
            !std::filesystem::path(governor->spillDirectory()).is_absolute() ||
            (governor->maxSpillBytes() > 0 &&
             input.stage_bytes() > static_cast<uint64_t>(governor->maxSpillBytes())) ||
            input.publication_intent_sha256() != request.publication_intent_sha256() ||
            input.transaction_uuid().size() != 16 || input.input_object_bytes() == 0 ||
            allocation.maximum_total_bytes() == 0 || allocation.maximum_total_bytes() > 256ULL * 1024 * 1024 ||
            input.metadata_bytes() > 8ULL * 1024 * 1024 || input.stage_bytes() > 256ULL * 1024 * 1024) {
          throw std::invalid_argument("Original Blob stage requires its configured Native spill and bounded grant");
        }
        LanceCBlobStageOptions local{};
        local.spill_directory = governor->spillDirectory().c_str();
        std::copy_n(input.publication_intent_sha256().begin(), sizeof(local.intent_sha256), local.intent_sha256);
        std::copy_n(input.transaction_uuid().begin(), sizeof(local.transaction_uuid), local.transaction_uuid);
        local.timestamp_nanos = input.timestamp_nanos();
        local.input_bytes = allocation.maximum_total_bytes();
        local.stage_bytes = input.stage_bytes();
        local.metadata_bytes = input.metadata_bytes();
        auto pool = governor->veloxMemoryManager()->addLeafPool("original-lance-blob-stage");
        auto arrowPool = std::make_shared<memory::ColumnarMemoryPool>(pool);
        auto budget = std::make_shared<resource::TaskObjectReadBudget>(input.input_object_bytes());
        const auto deadline = request.deadline_epoch_ms();
        inventory = owner.prepare(invocation, input, request.catalog(), request.security().tenant_id(),
            command.worker_local_storage_bindings(), local, std::move(arrowPool), budget,
            [now, deadline] { return deadline <= static_cast<uint64_t>(now()); });
        break;
      }
      case proto::RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE:
        inventory = owner.observe(invocation);
        break;
      case proto::RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_RETIRE:
        result.set_state(owner.retire(invocation)
            ? proto::LanceBlobStageControlResult::RETIRED : proto::LanceBlobStageControlResult::ABSENT);
        return success(result);
      default:
        throw std::invalid_argument("Unsupported original Blob stage control operation");
    }
    result.set_state(inventory ? proto::LanceBlobStageControlResult::PRESENT : proto::LanceBlobStageControlResult::ABSENT);
    if (inventory && !result.mutable_inventory()->ParseFromString(*inventory)) {
      throw std::runtime_error("Original Blob stage did not return its sealed inventory");
    }
    return success(result);
  } catch (const std::invalid_argument& error) {
    return failure(error, true);
  } catch (const std::exception& error) {
    return failure(error, false);
  }
}

proto::RuntimeCommandResponse NativeDatasetControl::drainBlobStage() {
  try {
    lance::LanceBlobStageOwner::instance().drain();
    proto::RuntimeCommandResponse result;
    result.set_success(true);
    return result;
  } catch (const std::exception& error) {
    return failure(error, false);
  }
}

}  // namespace pangrova::jni
