#include "lance/NativeDatasetControl.h"
#include "lance/LanceClosureProfile.h"

#include <vector>
#include <stdexcept>
#include <algorithm>
#include <array>
#include <optional>
#include <chrono>
#include <filesystem>
#include <string>
#include <string_view>

#include <arrow/buffer.h>
#include <arrow/c/abi.h>
#include <arrow/c/bridge.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/writer.h>

#include "engine/memory/ColumnarMemoryPool.h"
#include "engine/resource/FileContentIdentity.h"

#include "engine/velox/type/CanonicalPhysicalTypes.h"
#include "engine/resource/WorkerStorageAuthority.h"
#include "lance/LanceBlobStageOwner.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/resource/ExactObjectRoute.h"
#include "lance/LanceBlobStageAdmission.h"
#include "lance/LanceDatasetPublication.h"
#include "lance/LanceOrdinaryVectorProjection.h"
#include "engine/write/WriteArrowExport.h"
#include "engine/columnar/ArrowCData.h"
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

proto::RuntimeCommandResponse NativeDatasetControl::observeExternalManifest(
    const proto::RuntimeCommand& command) {
  try {
    if (!command.worker_local_storage_bindings().empty()) {
      throw std::invalid_argument("External metadata observation must not open a storage binding");
    }
    return success(lance::LanceDatasetPublication::observeExternalManifest(
        unpack<proto::LanceExternalManifestObservationRequest>(command)));
  } catch (const std::invalid_argument& error) {
    return failure(error, true);
  } catch (const std::exception& error) {
    return failure(error, false);
  }
}

proto::RuntimeCommandResponse NativeDatasetControl::schemaFingerprint(
    const proto::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor) {
  try {
    const auto request = unpack<proto::DatasetSchemaFingerprintRequest>(command);
    lance::LanceDatasetPublication::validateSchemaRequest(request);
    proto::ObjectStoreExecutionBinding identity;
    *identity.mutable_catalog() = request.catalog();
    identity.set_tenant_id(request.security().tenant_id());
    if (command.worker_local_storage_bindings_size() != 1 ||
        command.worker_local_storage_bindings(0).SerializeAsString() != identity.SerializeAsString()) {
      throw std::invalid_argument("Native schema requires the exact worker-local catalog and tenant identity");
    }
    if (!governor) throw std::runtime_error("Dataset schema fingerprint requires an initialized Native runtime");
    auto pool = governor->veloxMemoryManager()->addLeafPool("dataset-schema-fingerprint");
    const auto type = capability::canonicalPhysicalSchema(request.schema());
    const auto empty = facebook::velox::BaseVector::create(type, 0, pool.get());
    SchemaGuard schema;
    facebook::velox::exportToArrow(empty, schema.schema);
    SchemaGuard realtime;
    SchemaGuard vectorSchema;
    SchemaGuard vectorStorage;
    const auto eventProfile = request.schema_profile() == proto::LANCE_DATASET_SCHEMA_PROFILE_REALTIME_EVENT;
    const auto vectorProfile = request.schema_profile() == proto::LANCE_DATASET_SCHEMA_PROFILE_ORDINARY_VECTOR;
    if (vectorProfile) {
      columnar::ArrowCData physical;
      write::exportWriteArrowCData(std::dynamic_pointer_cast<facebook::velox::RowVector>(empty), pool.get(), physical);
      auto imported = arrow::ImportSchema(&physical.schema);
      if (!imported.ok()) throw std::invalid_argument(imported.status().ToString());
      lance::LanceOrdinaryVectorProjection::Declarations declarations;
      for (int ordinal = 0; ordinal < request.column_types_size(); ++ordinal) {
        if (!request.column_types(ordinal).canonical_sql().starts_with("VECTOR(")) continue;
        auto& column = declarations.emplace_back();
        column.set_column_ordinal(ordinal);
        *column.mutable_type() = request.column_types(ordinal);
      }
      lance::LanceOrdinaryVectorProjection projection(*imported, std::move(declarations));
      auto exported = arrow::ExportSchema(*projection.storageSchema(), &vectorStorage.schema);
      if (!exported.ok()) throw std::invalid_argument(exported.ToString());
      if (request.include_input_arrow_schema()) {
        exported = arrow::ExportSchema(*projection.schema(), &vectorSchema.schema);
        if (!exported.ok()) throw std::invalid_argument(exported.ToString());
      }
    }
    const auto fingerprint = eventProfile
        ? lance::LanceDatasetPublication::realtimeEventTableSchema(schema.schema, realtime.schema)
        : lance::LanceDatasetPublication::schemaFingerprint(vectorProfile ? vectorStorage.schema : schema.schema);
    proto::DatasetSchemaFingerprintResult result;
    result.mutable_physical_schema_sha256()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
    result.mutable_physical_schema_sha256()->set_digest(fingerprint.data(), fingerprint.size());
    if (eventProfile && request.has_event_genesis()) {
      lance::LanceDatasetPublication::prepareRealtimeEventGenesis(request, realtime.schema, result);
    }
    if (request.include_input_arrow_schema()) {
      SchemaGuard logical;
      ArrowSchema* selected = eventProfile ? &realtime.schema : vectorProfile ? &vectorSchema.schema : &schema.schema;
      if (!request.managed_blob_columns().empty()) {
        std::vector<const char*> columns;
        columns.reserve(request.managed_blob_columns_size());
        for (const auto& name : request.managed_blob_columns()) columns.push_back(name.c_str());
        const auto target = lance::LanceDatasetPublication::managedBlobInputSchema(
            schema.schema, columns, logical.schema);
        result.mutable_managed_blob_target_schema_sha256()->set_algorithm(proto::Checksum::ALGORITHM_SHA256);
        result.mutable_managed_blob_target_schema_sha256()->set_digest(target.data(), target.size());
        selected = &logical.schema;
      }
      // Ordinary input remains unchanged. The explicit Blob path supplies the
      // actual official logical schema used by the bounded producer.
      auto imported = arrow::ImportSchema(selected);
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
    if (!request.has_manifest_partition() || !request.manifest_partition().has_accepted_snapshot() ||
        !pangrova::lance::closure_profile::legacy(request.manifest_partition())) {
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
    if (request.has_protected_manifest_input() || request.has_ordinary_scalar_manifest() || request.has_quality_manifest()) {
      if (!command.worker_local_storage_bindings().empty() || command.has_attempt()) {
        throw std::invalid_argument("Protected manifest metadata cannot carry a storage binding or row task");
      }
      return success(lance::LanceDatasetPublication::scanProtectedManifest(request));
    }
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

proto::RuntimeCommandResponse NativeDatasetControl::observeRowDeletion(const proto::RuntimeCommand& command) {
  try {
    const auto request = unpack<proto::ObserveRowDeletionRequest>(command);
    if (!request.has_preparation()) throw std::invalid_argument("Mutation observation requires its original preparation");
    const auto& original = request.preparation();
    const auto storage = pangrova::resource::workerLocalStorage(command.worker_local_storage_bindings(), original.catalog(),
        original.security().tenant_id(), original.dataset_uri());
    return success(lance::LanceDatasetPublication::observeRowDeletion(request, storage));
  } catch (const std::invalid_argument& error) { return failure(error, true); }
    catch (const std::exception& error) { return failure(error, false); }
}

proto::RuntimeCommandResponse NativeDatasetControl::proveBlobExtent(const proto::RuntimeCommand& command) {
  try {
    const auto request = unpack<proto::LanceBlobExtentProofRequest>(command);
    if (!request.has_current() || !request.current().has_snapshot()) {
      throw std::invalid_argument("Original typed extent proof requires its accepted current pack");
    }
    const auto storage = pangrova::resource::workerLocalStorage(command.worker_local_storage_bindings(),
        request.catalog(), request.security().tenant_id(), request.current().snapshot().dataset_uri());
    return success(lance::LanceDatasetPublication::proveBlobExtent(request, storage));
  } catch (const std::invalid_argument& error) { return failure(error, true); }
    catch (const std::exception& error) { return failure(error, false); }
}

proto::RuntimeCommandResponse NativeDatasetControl::planBlob(const proto::RuntimeCommand& command) {
  try {
    const auto request = unpack<proto::LanceBlobPlanRequest>(command);
    if (!request.has_selection() || !request.selection().has_accepted_snapshot() ||
        (!pangrova::lance::closure_profile::legacy(request.selection()) &&
         !pangrova::lance::closure_profile::extentSelection(request.selection()))) {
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
    if (!request.has_selection() || !request.selection().has_accepted_snapshot() ||
        (!pangrova::lance::closure_profile::legacy(request.selection()) &&
         !pangrova::lance::closure_profile::extentSelection(request.selection()))) {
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
    const bool extent = request.closure_profile() == proto::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK;
    const bool prepare = type == proto::RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE;
    const bool finalize = type == proto::RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_FINALIZE_EXTENT ||
        type == proto::RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE_EXTENT;
    const bool profileValid = extent
        ? request.has_extent_finalize() == finalize &&
            (!prepare || (request.has_extent_successor_witness()
                ? pangrova::lance::closure_profile::extentSuccessor(request.input()) &&
                    pangrova::lance::closure_profile::successorWitness(request.input().append_base(),
                        request.extent_successor_witness())
                : (pangrova::lance::closure_profile::firstExtentMigration(request.input()) ||
                   pangrova::lance::closure_profile::extentCreate(request.input())))) &&
            (prepare || !request.has_extent_successor_witness()) &&
            request.GetReflection()->GetUnknownFields(request).empty()
        : !finalize && pangrova::lance::closure_profile::legacy(request);
    if (!profileValid || request.execution_id().empty() || request.invocation_id().size() != 32 ||
        request.request_sha256().size() != 32 || request.publication_intent_sha256().size() != 32 ||
        request.dataset_uri().empty() || request.exact_revision_scope_sha256().size() != 32 ||
        request.security().tenant_id().empty() || request.control_epoch() == 0 ||
        !request.has_execution_owner() || request.deadline_epoch_ms() <= static_cast<uint64_t>(now()) ||
        request.has_input() != (type == proto::RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE)) {
      throw std::invalid_argument("Blob stage requires its original issued control request");
    }
    auto& owner = lance::LanceBlobStageOwner::instance();
    const lance::LanceBlobStageInvocation invocation{request.execution_id(), request.invocation_id(),
        request.request_sha256(), request.security().tenant_id(), request.catalog().SerializeAsString(),
        request.dataset_uri(), request.exact_revision_scope_sha256(),
        static_cast<uint32_t>(request.closure_profile())};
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
        auto budget = std::make_shared<resource::TaskObjectReadBudget>(
            input.input_object_bytes(), request.security().tenant_id());
        const auto deadline = request.deadline_epoch_ms();
        inventory = owner.prepare(invocation, input, request.catalog(), request.security().tenant_id(),
            command.worker_local_storage_bindings(), local, std::move(arrowPool), budget,
            [now, deadline] { return deadline <= static_cast<uint64_t>(now()); }, deadline,
            request.has_extent_successor_witness() ? &request.extent_successor_witness() : nullptr);
        break;
      }
      case proto::RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE:
        inventory = owner.observe(invocation);
        break;
      case proto::RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_FINALIZE_EXTENT:
      case proto::RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE_EXTENT:
        inventory = owner.finalizeExtent(invocation, request.extent_finalize(),
            type == proto::RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE_EXTENT);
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

proto::RuntimeCommandResponse NativeDatasetControl::controlBlobStageMember(
    const proto::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor) {
  try {
    const auto request = unpack<proto::LanceBlobStageMemberRequest>(command);
    const auto& stage = request.stage();
    const auto& member = request.member();
    const bool extent = stage.closure_profile() == proto::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK;
    if ((extent && (!request.GetReflection()->GetUnknownFields(request).empty() ||
                    !member.GetReflection()->GetUnknownFields(member).empty() ||
                    !stage.GetReflection()->GetUnknownFields(stage).empty())) ||
        (!extent && !pangrova::lance::closure_profile::legacy(stage)) ||
        (extent ? member.role() == proto::LanceBlobStageInventory::Member::SEGMENT_MANIFEST
                : member.role() == proto::LanceBlobStageInventory::Member::EXTENT_PACK)) {
      throw std::invalid_argument("Extent-pack member requires a qualified original stage");
    }
    const auto type = command.command_type();
    const auto deadline = stage.deadline_epoch_ms();
    const auto requireCurrent = [deadline] {
      const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::system_clock::now().time_since_epoch()).count();
      if (deadline <= static_cast<uint64_t>(now)) throw std::runtime_error("Original Blob member deadline expired");
    };
    requireCurrent();
    if (stage.execution_id().empty() || stage.invocation_id().size() != 32 || stage.request_sha256().size() != 32 ||
        stage.publication_intent_sha256().size() != 32 || stage.exact_revision_scope_sha256().size() != 32 ||
        stage.security().tenant_id().empty() || stage.control_epoch() == 0 || !stage.has_execution_owner() ||
        stage.has_input() || stage.has_extent_finalize() || !stage.retirement_response_sha256().empty() || request.ordinal() >= 259 ||
        request.inventory_sha256().size() != 32 || member.sha256().size() != 32 || member.size_bytes() == 0 ||
        member.size_bytes() > lance::detail::kMaxSinglePut || member.role() < 1 || member.role() > (extent ? 6 : 5) ||
        request.has_acknowledged_revision() != (type == proto::RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_VERIFY)) {
      throw std::invalid_argument("Original Blob member requires its authentic sealed ordinal and scope");
    }
    lance::detail::requireMemberPath(member.relative_path());
    if (member.role() == proto::LanceBlobStageInventory::Member::SEGMENT_MANIFEST ||
        member.role() == proto::LanceBlobStageInventory::Member::EXTENT_PACK) {
      const auto hex = [](std::string_view bytes) {
        std::string result;
        result.reserve(bytes.size() * 2);
        constexpr std::string_view digits = "0123456789abcdef";
        for (unsigned char byte : bytes) {
          result.push_back(digits[byte >> 4]);
          result.push_back(digits[byte & 15]);
        }
        return result;
      };
      const auto maximum = extent ? 1024 * 1024 : 1024;
      const auto prefix = extent ? "_pangrova/blob-extents/" : "_pangrova/blob-segments/";
      if (member.size_bytes() > static_cast<uint64_t>(maximum) ||
          member.relative_path() != prefix + hex(stage.publication_intent_sha256())
              + "/" + hex(member.sha256()) + ".bin") {
        throw std::invalid_argument("Original Blob metadata member differs from its sealed identity");
      }
    }
    const auto& root = stage.dataset_uri();
    const auto uri = root + "/" + member.relative_path();
    const bool oss = root.starts_with("oss://");
    const auto provider = oss ? proto::ExactObjectRevisionRef::PROVIDER_OSS
        : proto::ExactObjectRevisionRef::PROVIDER_S3;
    const auto artifactProvider = oss ? resource::ArtifactObjectProvider::OSS : resource::ArtifactObjectProvider::S3;
    const auto [bucket, key] = resource::requireExactObjectLocation(provider, uri, false);
    (void)bucket;
    const auto& local = resource::requireWorkerLocalStorage(command.worker_local_storage_bindings(),
        stage.catalog(), stage.security().tenant_id(), uri);
    const auto catalogBytes = stage.catalog().SerializeAsString();
    const resource::OriginalOssBlobRoute route{root, stage.request_sha256(),
        type == proto::RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_VERIFY
            ? proto::QualifiedLanceOssBlobWrite::MEMBER_VERIFY
            : proto::QualifiedLanceOssBlobWrite::STAGE_PRODUCER, std::nullopt};
    if (oss) {
      if (!local.has_qualified_lance_oss_blob_write() ||
          local.qualified_lance_oss_blob_write().scope_sha256() != stage.exact_revision_scope_sha256()) {
        throw std::invalid_argument("Original OSS Blob member differs from its exact target scope");
      }
      (void)resource::requireOriginalOssBlobRoute(route, uri, local, stage.security().tenant_id());
    } else {
      resource::requireExactObjectRoute({provider, uri, key, stage.exact_revision_scope_sha256(), catalogBytes,
          root, resource::ExactObjectRouteProfile::ManagedSource}, local, stage.security().tenant_id());
    }
    const auto openStorage = [&] {
      return oss ? resource::openScopedOriginalOssBlobStorage(local.SerializeAsString(), route, uri)
          : resource::openScopedArtifactStorage(artifactProvider, local.SerializeAsString());
    };
    lance::BlobMemberIntent intent{{}, {}, request.ordinal(), static_cast<uint32_t>(member.role()),
        member.relative_path(), root, uri, {member.sha256(), member.size_bytes()}};
    std::copy_n(stage.publication_intent_sha256().begin(), intent.intent.size(), intent.intent.begin());
    std::copy_n(request.inventory_sha256().begin(), intent.inventory.size(), intent.inventory.begin());
    const lance::LanceBlobStageInvocation invocation{stage.execution_id(), stage.invocation_id(),
        stage.request_sha256(), stage.security().tenant_id(), catalogBytes, root, stage.exact_revision_scope_sha256(),
        static_cast<uint32_t>(stage.closure_profile())};
    proto::LanceBlobStageMemberResult result;
    result.set_invocation_id(stage.invocation_id());
    result.set_request_sha256(stage.request_sha256());
    result.set_ordinal(request.ordinal());
    std::optional<resource::ArtifactObjectRevision> receipt;
    std::array<char, 64 * 1024> scratch{};
    auto& owner = lance::LanceBlobStageOwner::instance();
    if (type == proto::RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_PUT) {
      if (!governor) throw std::runtime_error("Original Blob PUT requires initialized Native memory owner");
      auto pool = governor->veloxMemoryManager()->addLeafPool("original-lance-blob-member");
      auto storage = openStorage();
      owner.withStage(invocation, [&](lance::LanceBlobStageTransfer& current) {
        receipt.emplace(current.upload(intent, *storage, *pool, scratch, requireCurrent));
      });
    } else if (type == proto::RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_OBSERVE) {
      if (owner.observe(invocation)) {
        owner.withStage(invocation, [&](lance::LanceBlobStageTransfer& current) {
          const auto previous = current.observeUpload(intent);
          if (previous) receipt.emplace(*previous);
        });
      }
    } else if (type == proto::RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_VERIFY) {
      const auto& original = request.acknowledged_revision();
      if (!resource::validExactObjectRevisionEnvelope(original) || original.provider() != provider ||
          original.scope_sha256() != stage.exact_revision_scope_sha256() || original.object_key() != key ||
          original.size_bytes() != member.size_bytes()) {
        throw std::invalid_argument("Original Blob readback differs from the durable acknowledged revision");
      }
      receipt.emplace(artifactProvider, uri, original.version_id(), member.size_bytes(),
          member.sha256());
      auto storage = openStorage();
      auto budget = std::make_shared<resource::TaskObjectReadBudget>(member.size_bytes());
      lance::LanceBlobStageTransfer::verifyUploaded(intent, *storage, *receipt, *budget, scratch, requireCurrent);
    } else {
      throw std::invalid_argument("Unsupported original Blob member operation");
    }
    if (!receipt) {
      result.set_state(proto::LanceBlobStageMemberResult::ABSENT);
      return success(result);
    }
    result.set_state(type == proto::RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_VERIFY
        ? proto::LanceBlobStageMemberResult::VERIFIED : proto::LanceBlobStageMemberResult::ACKNOWLEDGED);
    auto* original = result.mutable_revision();
    original->set_provider(provider);
    original->set_scope_sha256(stage.exact_revision_scope_sha256());
    original->set_object_key(std::string(key));
    original->set_version_id(receipt->version());
    original->set_size_bytes(receipt->size());
    result.set_sha256(receipt->sha256());
    return success(result);
  } catch (const std::invalid_argument& error) {
    return failure(error, true);
  } catch (const std::exception& error) {
    return failure(error, false);
  }
}

proto::RuntimeCommandResponse NativeDatasetControl::observeBlobCandidate(const proto::RuntimeCommand& command) {
  try {
    const auto request = unpack<proto::LanceBlobCandidateObserveRequest>(command);
    if (!pangrova::lance::closure_profile::legacy(request) &&
        !pangrova::lance::closure_profile::firstExtentObserver(request) &&
        !pangrova::lance::closure_profile::extentSuccessorObserver(request) &&
        !pangrova::lance::closure_profile::extentCreateObserver(request)) {
      throw std::invalid_argument("Extent-pack candidate requires a qualified original observer");
    }
    const auto& stage = request.stage();
    const auto storage = resource::workerLocalStorage(command.worker_local_storage_bindings(),
        stage.catalog(), stage.security().tenant_id(), stage.dataset_uri());
    return success(lance::LanceDatasetPublication::observeBlobCandidate(request, storage));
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
