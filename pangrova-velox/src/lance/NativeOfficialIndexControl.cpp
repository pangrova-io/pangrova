// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#include "lance/NativeOfficialIndexControl.h"

#include <array>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>

#include "engine/observability/PangrovaLog.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/FileContentIdentity.h"
#include "engine/resource/OriginalOwnedStageSlot.h"
#include "engine/resource/RetainedPoolBuffer.h"
#include "engine/resource/WorkerStorageAuthority.h"
#include "engine/velox/memory/VeloxMemoryGovernor.h"
#include "lance/LanceStorageContext.h"
#include "lance/LanceOriginalReadOwners.h"
#include "engine/resource/storage/lease/StorageReadLease.h"
#include "lance/LanceRetainedS3Reader.h"
#include "lance_c_ffi.h"
#include "pangrova/protocol/v2/lance_official_index.pb.h"
#include "velox/common/memory/MemoryPool.h"

namespace pangrova::lance {
namespace {
namespace proto = protocol::v2;
constexpr uint64_t kDecodedBytes = 64ULL * 1024 * 1024;
constexpr uint64_t kIndexBytes = 64ULL * 1024 * 1024;
constexpr uint64_t kMetadataBytes = 8ULL * 1024 * 1024;
constexpr size_t kWireBytes = 16 * 1024 * 1024;

struct Returned final {
  LanceCBuffer value{};
  ~Returned() { lance_ffi_buffer_free(value); }
  std::string bytes() const {
    if (!value.data || value.len == 0 || value.len > kWireBytes) {
      throw std::runtime_error("Original official index command has no bounded actual Native result");
    }
    return {reinterpret_cast<const char*>(value.data), value.len};
  }
};
[[noreturn]] void failure(const char* operation) {
  const auto* error = lance_ffi_last_error();
  throw std::runtime_error(std::string(operation) + ": " + (error ? error : "no FFI diagnostic"));
}
proto::RuntimeCommandResponse failed(const std::exception& error, bool invalid) {
  proto::RuntimeCommandResponse response;
  auto* detail = response.mutable_error();
  detail->set_error_class(invalid ? proto::ERROR_CLASS_INVALID_REQUEST : proto::ERROR_CLASS_INTERNAL);
  detail->set_code(invalid ? "INVALID_OFFICIAL_INDEX_CONTROL" : "OFFICIAL_INDEX_CONTROL_FAILED");
  detail->set_message(error.what());
  detail->set_failed_component("native-official-index");
  detail->set_retryable(false);
  return response;
}
template <typename Result>
proto::RuntimeCommandResponse success(const Result& result) {
  proto::RuntimeCommandResponse response;
  response.set_success(true);
  response.mutable_payload()->PackFrom(result);
  return response;
}
template <typename Request>
Request unpack(const proto::RuntimeCommand& command) {
  Request request;
  if (!command.has_payload() || command.payload().value().size() > kWireBytes ||
      command.payload().type_url() != "type.googleapis.com/" + request.GetDescriptor()->full_name() ||
      !command.payload().UnpackTo(&request)) {
    throw std::invalid_argument("Private official index control requires its exact typed current command");
  }
  return request;
}
template <typename Result>
Result decode(const std::string& bytes) {
  Result result;
  if (!result.ParseFromString(bytes)) throw std::runtime_error("Original official index SDK result is malformed");
  return result;
}
std::string sha256(const std::string& bytes) {
  resource::FileContentDigest digest;
  digest.append(bytes);
  return digest.finish().sha256;
}
bool sha(const proto::Checksum& value) {
  return value.algorithm() == proto::Checksum::ALGORITHM_SHA256 && value.digest().size() == 32;
}

struct OriginalOfficialInvocation {
  std::string execution;
  std::string fingerprint;
  std::string requestSha;
  std::string worker;
  std::string workerIdentity;
  bool operator==(const OriginalOfficialInvocation&) const = default;
};
struct Messages {
  static constexpr const char* alreadyActive = "Original official index stage runtime already active";
  static constexpr const char* notAvailable = "Original official index stage slot is unavailable";
  static constexpr const char* missingResult = "Original official index SDK stage result is absent";
  static constexpr const char* missingInventory = "Original official index SDK stage inventory is absent";
  static constexpr const char* missingOwner = "Original official index stage has no live owner";
  static constexpr const char* unconfirmed = "Original official index stage result is unconfirmed";
};

OriginalOfficialInvocation identity(const proto::LanceOfficialIndexPrepareRequest& request) {
  if (request.execution_id().empty() || request.proposal_fingerprint().size() != 64 ||
      request.target_worker_id().empty() || !request.has_target_worker() ||
      request.target_worker().admission_domain_id().empty() || request.target_worker().incarnation_id().empty() ||
      !request.has_accepted_source() || !request.has_catalog() || !request.has_security() ||
      request.accepted_source().catalog().SerializeAsString() != request.catalog().SerializeAsString() ||
      request.accepted_source().tenant_id() != request.security().tenant_id() ||
      request.accepted_source().exact_revision_scope_sha256().size() != 32 ||
      !request.has_spec() ||
      request.spec().row_domain() != proto::LANCE_OFFICIAL_INDEX_ROW_DOMAIN_STABLE_ID ||
      (request.spec().has_vector() == request.spec().has_text()) ||
      (request.spec().has_vector() &&
          (request.spec().vector().dimensions() == 0 || request.spec().vector().dimensions() > 4096)) ||
      (request.spec().has_text() &&
          request.spec().text().tokenizer_profile() != proto::LANCE_BM25_TOKENIZER_PROFILE_SIMPLE_ENGLISH_15) ||
      request.source_read_budget_bytes() == 0 || request.index_write_budget_bytes() == 0 ||
      request.index_write_budget_bytes() > kIndexBytes || request.metadata_budget_bytes() == 0 ||
      request.metadata_budget_bytes() > kMetadataBytes) {
    throw std::invalid_argument("Original official index command differs from its exact retained cohort");
  }
  return {request.execution_id(), request.proposal_fingerprint(), sha256(request.SerializeAsString()),
      request.target_worker_id(), request.target_worker().SerializeAsString()};
}

std::string localBinding(const proto::RuntimeCommand& command, const proto::LanceOfficialIndexPrepareRequest& request) {
  if (command.worker_local_storage_bindings_size() != 1) {
    throw std::invalid_argument("Original official index command requires one actual Worker-local storage binding");
  }
  return resource::workerLocalStorage(command.worker_local_storage_bindings(), request.catalog(),
      request.security().tenant_id(), request.accepted_source().dataset_uri());
}

class OfficialStage final {
 public:
  OfficialStage(const proto::LanceOfficialIndexPrepareRequest& request, std::string binding,
      velox::VeloxMemoryGovernor& governor)
      : binding_(std::move(binding)), storage_(binding_) {
    if (!governor.spillEnabled() || governor.spillDirectory().empty() ||
        !std::filesystem::path(governor.spillDirectory()).is_absolute() ||
        (governor.maxSpillBytes() > 0 &&
         request.index_write_budget_bytes() > static_cast<uint64_t>(governor.maxSpillBytes()))) {
      throw std::invalid_argument("Original official index stage requires its configured Native spill grant");
    }
    if (lance_ffi_abi_version() != PANGROVA_LANCE_C_FFI_ABI_VERSION) {
      throw std::runtime_error("Original official index SDK ABI identity differs");
    }
    // The original Worker host has separately reserved the private bounded
    // decoded memory and catalog read scope for this exact active stage.
    LanceCScalarIndexStageOptions options{governor.spillDirectory().c_str(),
        request.source_read_budget_bytes(), request.index_write_budget_bytes(), kDecodedBytes};
    const auto bytes = request.SerializeAsString();
    Returned returned;
    handle_.reset(lance_ffi_official_index_stage_prepare(storage_.get(),
        reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(), &options, &returned.value));
    if (!handle_) failure("Original official index stage preparation failed");
    result_ = returned.bytes();
    const auto result = decode<proto::LanceOfficialIndexPrepareResult>(result_);
    if (!result.sdk_joined() || !sha(result.prepare_request_sha256()) ||
        result.prepare_request_sha256().digest() != sha256(bytes) ||
        !result.has_spec() || result.spec().SerializeAsString() != request.spec().SerializeAsString() ||
        !sha(result.index_details_sha256()) || result.index_uuid() != request.index_uuid() ||
        result.stable_field_id() != request.stable_field_id() ||
        result.indexed_rows() != request.expected_rows()) {
      throw std::runtime_error("Original official index preparation did not join its actual SDK input owner");
    }
  }
  std::string describeSealedInventory() const { return result_; }

  proto::LanceOfficialIndexMemberPutResult put(const proto::LanceOfficialIndexMemberPutRequest& request,
      const std::string& currentBinding, velox::VeloxMemoryGovernor& governor) {
    if (!handle_ || currentBinding != binding_ || !request.has_member() ||
        request.member().size_bytes() == 0 || request.member().size_bytes() > kIndexBytes) {
      throw std::invalid_argument("Original official index member differs from its actual retained stage owner");
    }
    const auto bytes = request.SerializeAsString();
    LanceCNativePayload payload{};
    using Pool = facebook::velox::memory::MemoryPool;
    std::unique_ptr<resource::RetainedPoolBuffer<Pool>> allocation;
    if (!request.has_acknowledged_revision()) {
      auto pool = governor.veloxMemoryManager()->addLeafPool("original-lance-official-index-member");
      allocation = std::make_unique<resource::RetainedPoolBuffer<Pool>>(std::move(pool), request.member().size_bytes());
      payload = {reinterpret_cast<uint8_t*>(allocation->data()), allocation->size(), allocation.get(),
          [](void* context) noexcept { resource::RetainedPoolBuffer<Pool>::release(nullptr, context); }};
    }
    Returned returned;
    // The C ABI adopts the actual allocation even on error. A durable
    // ACK reopen passes no payload and cannot re-enter physical create.
    allocation.release();
    if (lance_ffi_official_index_stage_member_put(handle_.get(), storage_.get(),
        reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(), payload, &returned.value) != 0) {
      failure("Original official index member result is unconfirmed");
    }
    return decode<proto::LanceOfficialIndexMemberPutResult>(returned.bytes());
  }

  void verifyRetirement(const proto::LanceOfficialIndexRetireRequest& request, const std::string& currentBinding) const {
    const auto bytes = request.SerializeAsString();
    if (!handle_ || currentBinding != binding_ || lance_ffi_official_index_stage_validate_retire(handle_.get(),
        reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size()) != 0) {
      failure("Original official index retirement proof is unconfirmed");
    }
  }
  void retire() {
    if (!handle_) return;
    if (lance_ffi_official_index_stage_close(handle_.get()) != 0) {
      failure("Original official index local stage drain is unconfirmed");
    }
    handle_.release(); // Native destroyed it only after actual cleanup.
  }
 private:
  struct Deleter {
    void operator()(LanceCOfficialIndexStage* handle) const noexcept {
      if (handle && lance_ffi_official_index_stage_close(handle) != 0) {
        // Never report success or free a still-live SDK payload owner.
        PANGROVA_LOG(ERROR) << "original official index local stage release is unconfirmed";
      }
    }
  };
  const std::string binding_;
  const LanceStorageContext storage_;
  std::string result_;
  std::unique_ptr<LanceCOfficialIndexStage, Deleter> handle_;
};

using OfficialStageSlot = resource::OriginalOwnedStageSlot<OriginalOfficialInvocation, OfficialStage, Messages>;
OfficialStageSlot& slot() {
  static OfficialStageSlot owner;
  return owner;
}

proto::RuntimeCommandResponse prepare(const proto::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor) {
  const auto request = unpack<proto::LanceOfficialIndexPrepareRequest>(command);
  const auto original = identity(request);
  if (!governor) throw std::runtime_error("Original official index stage requires initialized Native resource owner");
  auto binding = localBinding(command, request);
  const auto bytes = slot().prepare(original, [&] {
    return std::make_unique<OfficialStage>(request, std::move(binding), *governor);
  });
  return success(decode<proto::LanceOfficialIndexPrepareResult>(bytes));
}
proto::RuntimeCommandResponse member(const proto::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor) {
  const auto request = unpack<proto::LanceOfficialIndexMemberPutRequest>(command);
  if (!request.has_original() || !governor) {
    throw std::invalid_argument("Original official index member lacks its actual stage and Native resource owner");
  }
  const auto original = identity(request.original());
  const auto binding = localBinding(command, request.original());
  proto::LanceOfficialIndexMemberPutResult result;
  slot().withStage(original, [&](OfficialStage& stage) { result = stage.put(request, binding, *governor); });
  return success(result);
}
proto::RuntimeCommandResponse observe(const proto::RuntimeCommand& command) {
  const auto request = unpack<proto::LanceOfficialIndexObserveRequest>(command);
  if (!request.has_original() || request.object_read_budget_bytes() == 0) {
    throw std::invalid_argument("Original official index observer lacks its actual separate read grant");
  }
  identity(request.original());
  const LanceStorageContext storage(localBinding(command, request.original()));
  const auto bytes = request.SerializeAsString();
  Returned returned;
  if (lance_ffi_official_index_observe(storage.get(), reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(),
      request.object_read_budget_bytes(), kDecodedBytes, &returned.value) != 0) {
    failure("Original independent official index observation failed");
  }
  const auto result = decode<proto::LanceOfficialIndexObserveResult>(returned.bytes());
  if (!result.sdk_joined() || !result.complete_coverage() || !result.has_spec() ||
      result.spec().SerializeAsString() != request.original().spec().SerializeAsString() ||
      !sha(result.index_details_sha256()) || result.indexed_rows() != request.original().expected_rows()) {
    throw std::runtime_error("Original official index independent observation did not join or cover its population");
  }
  return success(result);
}

// One retained manifest from the actual original query owner. The private
// read route has no access to the local publication stage or provider PUT.
proto::RuntimeCommandResponse readPlan(const proto::RuntimeCommand& command) {
  const auto request = unpack<proto::LanceOfficialIndexReadControlRequest>(command);
  if (!request.has_plan() || !request.has_catalog() || !request.has_security() ||
      request.execution_id().empty() || !request.has_execution_owner() || request.control_epoch() == 0 ||
      request.target_worker_id().empty() || !request.has_target_worker()) {
    throw std::invalid_argument("Official ranked read planning requires its original retained query");
  }
  const auto& plan = request.plan();
  const auto& accepted = plan.accepted_snapshot();
  const auto& receipts = plan.manifest_only();
  if (!plan.has_accepted_snapshot() || !plan.has_manifest_only() || !plan.has_field_id() || !plan.has_spec() ||
      plan.field_id() < 0 || plan.deadline_epoch_ms() == 0 ||
      plan.metadata_budget_bytes() == 0 || plan.metadata_budget_bytes() > kMetadataBytes ||
      accepted.size_bytes() == 0 || accepted.size_bytes() > plan.metadata_budget_bytes() ||
      !accepted.has_catalog() || accepted.catalog().SerializeAsString() != request.catalog().SerializeAsString() ||
      accepted.tenant_id() != request.security().tenant_id() || accepted.tenant_id().empty() ||
      accepted.exact_revision_scope_sha256().size() != 32 || !receipts.has_manifest() ||
      receipts.objects_size() != 0 || receipts.physical_projection_size() != 0 ||
      command.worker_local_storage_bindings_size() != 1) {
    throw std::invalid_argument("Official ranked read planning differs from the original bounded manifest scope");
  }
  const auto bytes = resource::workerLocalStorage(command.worker_local_storage_bindings(), request.catalog(),
      request.security().tenant_id(), accepted.dataset_uri());
  proto::ObjectStoreExecutionBinding local;
  if (!local.ParseFromString(bytes) || !local.has_s3() || local.has_oss()) {
    throw std::invalid_argument("Official ranked read planning requires its original qualified S3 provider");
  }
  const LanceStorageContext storage(bytes);
  auto budget = std::make_shared<resource::TaskObjectReadBudget>(plan.metadata_budget_bytes());
  auto lease = std::make_shared<resource::StorageReadLease>(budget,
      resource::StorageReadLease::Deadline::max(), 1, resource::kExactReadRangeBytes);
  const std::array<const proto::LanceReadObjectReceipt*, 1> manifest{&receipts.manifest()};
  const auto planBytes = plan.SerializeAsString();
  Returned returned;
  try {
    LanceOriginalReadOwners owners(accepted, manifest, local, request.security().tenant_id(),
        lease, plan.deadline_epoch_ms(), resource::StorageReadLease::Deadline::max(),
        [&](const proto::LanceReadObjectReceipt& original) {
          return openRetainedS3Reader(storage.get(), accepted, original,
              local, request.security().tenant_id());
        });
    auto slots = owners.slots();
    if (lance_ffi_plan_official_index_read(reinterpret_cast<const uint8_t*>(planBytes.data()), planBytes.size(),
        slots.data(), &returned.value) != 0) {
      failure("Original official metadata planning did not join");
    }
  } catch (...) {
    lease->revokeAndDrain();
    budget->stopAndDrain();
    throw;
  }
  lease->revokeAndDrain();
  budget->stopAndDrain();
  auto result = decode<proto::LanceOfficialIndexReadPlanResult>(returned.bytes());
  if (!result.sdk_joined() || !result.has_accepted_snapshot() || !result.has_spec() ||
      result.spec().SerializeAsString() != plan.spec().SerializeAsString() ||
      result.index_details_sha256().size() != 32 ||
      result.accepted_snapshot().SerializeAsString() != accepted.SerializeAsString()) {
    throw std::runtime_error("Scalar metadata result lacks its original joined manifest");
  }
  return success(result);
}

proto::RuntimeCommandResponse retire(const proto::RuntimeCommand& command) {
  const auto request = unpack<proto::LanceOfficialIndexRetireRequest>(command);
  if (!request.has_observation() || !request.observation().has_original() || !request.has_observed() ||
      !sha(request.observation_response_sha256()) ||
      request.observation_response_sha256().digest() != sha256(request.observed().SerializeAsString()) ||
      !sha(request.observed().observe_request_sha256()) ||
      request.observed().observe_request_sha256().digest() != sha256(request.observation().SerializeAsString()) ||
      !sha(request.observation().prepare_response_sha256())) {
    throw std::invalid_argument("Original official index retirement lacks exact durable observation facts");
  }
  const auto original = identity(request.observation().original());
  const auto binding = localBinding(command, request.observation().original());
  // The immutable observation/response digest identifies the actual prior
  // retirement independently of the current authenticated owner's deadline.
  const auto proof = request.observed().observe_request_sha256().digest()
      + request.observation_response_sha256().digest();
  const bool retired = slot().retireWithProof(original, proof,
      [&](OfficialStage& stage) { stage.verifyRetirement(request, binding); });
  proto::LanceOfficialIndexRetireResult result;
  result.set_proposal_fingerprint(original.fingerprint);
  *result.mutable_prepare_response_sha256() = request.observation().prepare_response_sha256();
  *result.mutable_observation_response_sha256() = request.observation_response_sha256();
  result.set_sdk_retired(retired);
  return success(result);
}

}  // namespace

void NativeOfficialIndexControl::activate() { slot().activate(); }
void NativeOfficialIndexControl::drain() { slot().drain(); }

proto::RuntimeCommandResponse NativeOfficialIndexControl::execute(
    const proto::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor) {
  try {
    if (command.has_attempt()) throw std::invalid_argument("Official index control is not a generic task command");
    switch (command.command_type()) {
      case proto::RUNTIME_COMMAND_TYPE_PREPARE_LANCE_OFFICIAL_INDEX: return prepare(command, governor);
      case proto::RUNTIME_COMMAND_TYPE_OBSERVE_LANCE_OFFICIAL_INDEX: return observe(command);
      case proto::RUNTIME_COMMAND_TYPE_PUT_LANCE_OFFICIAL_INDEX_MEMBER: return member(command, governor);
      case proto::RUNTIME_COMMAND_TYPE_RETIRE_LANCE_OFFICIAL_INDEX: return retire(command);
      case proto::RUNTIME_COMMAND_TYPE_LANCE_OFFICIAL_INDEX_READ_PLAN: return readPlan(command);
      case proto::RUNTIME_COMMAND_TYPE_DRAIN_LANCE_OFFICIAL_INDEX_LOCAL: {
        // Only process-local JNI shutdown calls this; the existing HTTP
        // dataset service must never admit this command.
        if (command.has_payload() || command.has_attempt() || command.worker_local_storage_bindings_size() != 0) {
          throw std::invalid_argument("Official index local drain is not a network command");
        }
        drain();
        proto::RuntimeCommandResponse result;
        result.set_success(true);
        return result;
      }
      default: throw std::invalid_argument("Unsupported original official index command");
    }
  } catch (const std::invalid_argument& error) {
    return failed(error, true);
  } catch (const std::exception& error) {
    return failed(error, false);
  }
}

}  // namespace pangrova::lance
