// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#include "lance/NativeScalarIndexControl.h"
#include "lance/LanceClosureProfile.h"

#include <array>
#include <atomic>
#include <cstring>
#include <exception>
#include <istream>
#include <vector>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>

#include "engine/observability/PangrovaLog.h"
#include "engine/resource/FileContentIdentity.h"
#include "engine/resource/BoundedCallVersionReader.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/OrdinaryFileProviderSession.h"
#include "engine/resource/storage/lease/ScopedTaskReadDeadline.h"
#include "engine/resource/TaskObjectReadBudget.h"
#ifdef PANGROVA_LINK_OSS_READER
#include "engine/resource/oss/OssVersionedPutBody.h"
#endif
#include "engine/resource/OriginalOwnedStageSlot.h"
#include "engine/resource/RetainedPoolBuffer.h"
#include "engine/resource/ScopedSourceReaderFactory.h"
#include "engine/resource/storage/lease/StorageReadLease.h"
#include "lance/LanceRetainedS3Reader.h"
#include "lance/LanceOriginalReadOwners.h"
#include "engine/resource/WorkerStorageAuthority.h"
#include "engine/velox/memory/VeloxMemoryGovernor.h"
#include "lance/LanceStorageContext.h"
#include "lance_c_ffi.h"
#include "pangrova/protocol/v2/lance_index.pb.h"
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
      throw std::runtime_error("Original scalar command has no bounded actual Native result");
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
  detail->set_code(invalid ? "INVALID_SCALAR_INDEX_CONTROL" : "SCALAR_INDEX_CONTROL_FAILED");
  detail->set_message(error.what());
  detail->set_failed_component("native-scalar-index");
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
    throw std::invalid_argument("Private scalar control requires its exact typed current command");
  }
  return request;
}
template <typename Result>
Result decode(const std::string& bytes) {
  Result result;
  if (!result.ParseFromString(bytes)) throw std::runtime_error("Original scalar SDK result is malformed");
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

struct OriginalScalarInvocation {
  std::string execution;
  std::string fingerprint;
  std::string requestSha;
  std::string worker;
  std::string workerIdentity;
  bool operator==(const OriginalScalarInvocation&) const = default;
};
struct Messages {
  static constexpr const char* alreadyActive = "Original scalar stage runtime already active";
  static constexpr const char* notAvailable = "Original scalar stage slot is unavailable";
  static constexpr const char* missingResult = "Original scalar SDK stage result is absent";
  static constexpr const char* missingInventory = "Original scalar SDK stage inventory is absent";
  static constexpr const char* missingOwner = "Original scalar stage has no live owner";
  static constexpr const char* unconfirmed = "Original scalar stage result is unconfirmed";
};

OriginalScalarInvocation identity(const proto::LanceScalarIndexPrepareRequest& request) {
  if (request.execution_id().empty() || request.proposal_fingerprint().size() != 64 ||
      request.target_worker_id().empty() || !request.has_target_worker() ||
      request.target_worker().admission_domain_id().empty() || request.target_worker().incarnation_id().empty() ||
      !request.has_accepted_source() || !request.has_catalog() || !request.has_security() ||
      request.accepted_source().catalog().SerializeAsString() != request.catalog().SerializeAsString() ||
      request.accepted_source().tenant_id() != request.security().tenant_id() ||
      request.accepted_source().exact_revision_scope_sha256().size() != 32 ||
      request.source_read_budget_bytes() == 0 || request.index_write_budget_bytes() == 0 ||
      request.index_write_budget_bytes() > kIndexBytes || request.metadata_budget_bytes() == 0 ||
      request.metadata_budget_bytes() > kMetadataBytes) {
    throw std::invalid_argument("Original scalar command differs from its exact retained cohort");
  }
  return {request.execution_id(), request.proposal_fingerprint(), sha256(request.SerializeAsString()),
      request.target_worker_id(), request.target_worker().SerializeAsString()};
}

std::string localBinding(const proto::RuntimeCommand& command, const proto::LanceScalarIndexPrepareRequest& request) {
  if (command.worker_local_storage_bindings_size() != 1) {
    throw std::invalid_argument("Original scalar command requires one actual Worker-local storage binding");
  }
  return resource::workerLocalStorage(command.worker_local_storage_bindings(), request.catalog(),
      request.security().tenant_id(), request.accepted_source().dataset_uri());
}

// The host has checked the original signed command. The V4 session is
// additionally bound to that exact catalog, tenant, SSE policy and scope.
template <typename Call>
void withOssScalarOwners(const proto::LanceScalarIndexPrepareRequest& request,
    const proto::LanceScalarIndexObserveRequest* observation, const std::string& binding, Call&& call) {
  const auto& accepted = request.accepted_source();
  const auto& receipts = request.exact_receipts();
  if (!pangrova::lance::closure_profile::legacy(accepted) || !pangrova::lance::closure_profile::legacy(receipts)) {
    throw std::invalid_argument("Extent-pack closure cannot describe a legacy scalar index");
  }
  proto::ObjectStoreExecutionBinding local;
  if (!local.ParseFromString(binding) || !local.GetReflection()->GetUnknownFields(local).empty() ||
      !local.has_oss() || local.has_s3() || !local.has_ordinary_oss_write_policy() ||
      !accepted.dataset_uri().starts_with("oss://") || !request.second_segment_uuid().empty() ||
      request.sdk_fragments_size() != 0 || request.has_sdk_residual_fragment() ||
      !receipts.has_manifest() || receipts.objects_size() < 1 || receipts.objects_size() > 256 ||
      receipts.complete_data_objects() != static_cast<uint64_t>(receipts.objects_size()) ||
      (observation && (!observation->has_manifest() || !observation->has_transaction() ||
          observation->index_members_size() < 1 ||
          observation->index_members_size() + receipts.objects_size() > 256))) {
    throw std::invalid_argument("OSS BTree requires the original reserved single-segment V4 owner");
  }
  const auto& root = accepted.dataset_uri();
  const auto& scope = accepted.exact_revision_scope_sha256();
  const auto& tenant = request.security().tenant_id();
  auto session = std::make_shared<resource::OrdinaryFileProviderSession>(local, request.catalog(),
      root, scope, tenant, root + "/" + receipts.manifest().relative_path());
  std::vector<const proto::LanceReadObjectReceipt*> members{&receipts.manifest()};
  for (const auto& member : receipts.objects()) members.push_back(&member);
  if (observation) {
    for (const auto& member : observation->index_members()) members.push_back(&member);
    members.push_back(&observation->manifest());
    members.push_back(&observation->transaction());
  }
  const auto bytes = observation ? observation->object_read_budget_bytes() : request.source_read_budget_bytes();
  const auto deadline = observation ? observation->deadline_epoch_ms() : request.deadline_epoch_ms();
  auto budget = std::make_shared<resource::TaskObjectReadBudget>(bytes);
  auto calls = std::make_shared<std::atomic_uint32_t>(8192);
  using Lease = resource::StorageReadLease;
  auto lease = std::make_shared<Lease>(budget, Lease::Deadline::max(), 1, resource::kExactReadRangeBytes);
  try {
    LanceOriginalReadOwners owners(request.catalog(), root, scope, members, local, tenant, lease,
        deadline, Lease::Deadline::max(), [session, root, calls](const proto::LanceReadObjectReceipt& member) {
          auto reader = session->openVersion(root + "/" + member.relative_path(), member.revision());
          return std::make_unique<resource::BoundedCallVersionReader>(std::move(reader), calls);
        });
    call(owners.slots(), session);
  } catch (...) {
    lease->revokeAndDrain();
    budget->stopAndDrain();
    throw;
  }
  lease->revokeAndDrain();
  budget->stopAndDrain();
}

#ifdef PANGROVA_LINK_OSS_READER
// A read-only view of Rust's sealed Velox allocation. OSS inspects the
// complete payload, rewinds once and checks the SHA again while uploading.
class IndexPayloadView final : public std::streambuf {
 public:
  IndexPayloadView(const uint8_t* bytes, size_t size) {
    auto* first = const_cast<char*>(reinterpret_cast<const char*>(bytes));
    setg(first, first, first + size);
  }
 private:
  pos_type seekoff(off_type offset, std::ios_base::seekdir way, std::ios_base::openmode mode) override {
    if (offset != 0 || way != std::ios_base::beg || mode != std::ios_base::in) return pos_type(off_type(-1));
    setg(eback(), eback(), egptr());
    return pos_type(0);
  }
};

struct OssScalarWriter {
  const resource::OrdinaryFileProviderSession& session;
  const proto::LanceScalarIndexMemberPutRequest& request;
  velox::VeloxMemoryGovernor& governor;
  std::exception_ptr failure{};

  static size_t put(void* context, const uint8_t* data, size_t size, uint8_t* result, size_t capacity) noexcept {
    auto& writer = *static_cast<OssScalarWriter*>(context);
    try {
      const auto& member = writer.request.member();
      const auto& original = writer.request.original();
      if (!data || !result || !size || size != member.size_bytes() || !sha(member.content_sha256()) ||
          !member.relative_path().starts_with("_indices/" + original.index_uuid() + "/")) {
        throw std::invalid_argument("OSS BTree START differs from the original stage");
      }
      auto deadline = resource::ScopedTaskReadDeadline::admit(writer.request.deadline_epoch_ms());
      auto checkpoint = [&deadline] {
        if (!deadline || !deadline->callDeadline()) throw std::runtime_error("Expired OSS BTree member START");
      };
      checkpoint();
      const auto uri = original.accepted_source().dataset_uri() + "/" + member.relative_path();
      (void)writer.session.requireKey(uri);
      IndexPayloadView view(data, size);
      std::istream input(&view);
      const resource::FileContentIdentity content{member.content_sha256().digest(), size};
      auto pool = writer.governor.veloxMemoryManager()->addLeafPool("original-oss-btree-md5-window");
      auto body = resource::withRetainedPoolScratch(pool,
          std::min(size, resource::OssVersionedPutBody::kWindowBytes), [&](std::span<char> scratch) {
            return std::make_unique<resource::OssVersionedPutBody>(input, content, scratch, checkpoint);
          });
      checkpoint();
      const auto version = writer.session.oss().putVersioned(uri, *body, writer.session.encryption());
      if (!body->complete() || version.empty() || version.size() > capacity) {
        throw std::runtime_error("Incomplete original OSS BTree version receipt");
      }
      std::memcpy(result, version.data(), version.size());
      return version.size();
    } catch (...) {
      writer.failure = std::current_exception();
      return 0;
    }
  }
};
#endif

class ScalarStage final {
 public:
  ScalarStage(const proto::LanceScalarIndexPrepareRequest& request, std::string binding,
      velox::VeloxMemoryGovernor& governor)
      : binding_(std::move(binding)) {
    if (!governor.spillEnabled() || governor.spillDirectory().empty() ||
        !std::filesystem::path(governor.spillDirectory()).is_absolute() ||
        (governor.maxSpillBytes() > 0 &&
         request.index_write_budget_bytes() > static_cast<uint64_t>(governor.maxSpillBytes()))) {
      throw std::invalid_argument("Original scalar stage requires its configured Native spill grant");
    }
    if (lance_ffi_abi_version() != PANGROVA_LANCE_C_FFI_ABI_VERSION) {
      throw std::runtime_error("Original scalar SDK ABI identity differs");
    }
    // The original Worker host has separately reserved the private bounded
    // decoded memory and catalog read scope for this exact active stage.
    LanceCScalarIndexStageOptions options{governor.spillDirectory().c_str(),
        request.source_read_budget_bytes(), request.index_write_budget_bytes(), kDecodedBytes};
    const auto bytes = request.SerializeAsString();
    Returned returned;
    if (request.accepted_source().dataset_uri().starts_with("oss://")) {
      withOssScalarOwners(request, nullptr, binding_, [&](auto slots, const auto& session) {
        oss_ = session;
        handle_.reset(lance_ffi_oss_scalar_index_prepare_from_joined(
            reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(), slots.data(), slots.size(),
            &options, &returned.value));
      });
    } else {
      storage_ = std::make_unique<LanceStorageContext>(binding_);
      handle_.reset(lance_ffi_scalar_index_stage_prepare(storage_->get(),
          reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(), &options, &returned.value));
    }
    if (!handle_) failure("Original scalar stage preparation failed");
    result_ = returned.bytes();
    const auto result = decode<proto::LanceScalarIndexPrepareResult>(result_);
    if (!result.sdk_joined() || !sha(result.prepare_request_sha256()) ||
        result.prepare_request_sha256().digest() != sha256(bytes)) {
      throw std::runtime_error("Original scalar preparation did not join its actual SDK input owner");
    }
  }
  std::string describeSealedInventory() const { return result_; }

  proto::LanceScalarIndexMemberPutResult put(const proto::LanceScalarIndexMemberPutRequest& request,
      const std::string& currentBinding, velox::VeloxMemoryGovernor& governor) {
    if (!handle_ || currentBinding != binding_ || !request.has_member() ||
        request.member().size_bytes() == 0 || request.member().size_bytes() > kIndexBytes) {
      throw std::invalid_argument("Original scalar member differs from its actual retained stage owner");
    }
    const auto bytes = request.SerializeAsString();
    LanceCNativePayload payload{};
    using Pool = facebook::velox::memory::MemoryPool;
    std::unique_ptr<resource::RetainedPoolBuffer<Pool>> allocation;
    if (!request.has_acknowledged_revision()) {
      auto pool = governor.veloxMemoryManager()->addLeafPool("original-lance-scalar-index-member");
      allocation = std::make_unique<resource::RetainedPoolBuffer<Pool>>(std::move(pool), request.member().size_bytes());
      payload = {reinterpret_cast<uint8_t*>(allocation->data()), allocation->size(), allocation.get(),
          [](void* context) noexcept { resource::RetainedPoolBuffer<Pool>::release(nullptr, context); }};
    }
    Returned returned;
    // The C ABI adopts the actual allocation even on error. A durable
    // ACK reopen passes no payload and cannot re-enter physical create.
    if (oss_) {
#ifdef PANGROVA_LINK_OSS_READER
      OssScalarWriter writer{*oss_, request, governor};
      const bool start = !request.has_acknowledged_revision();
      allocation.release();
      const auto status = lance_ffi_oss_scalar_index_member_put(handle_.get(),
          reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(), payload, start ? &writer : nullptr,
          start ? &OssScalarWriter::put : nullptr, &returned.value);
      if (writer.failure) std::rethrow_exception(writer.failure);
      if (status != 0) failure("Original OSS BTree member result is unconfirmed");
      return decode<proto::LanceScalarIndexMemberPutResult>(returned.bytes());
#else
      throw std::logic_error("OSS BTree requires the linked V4 provider");
#endif
    }
    allocation.release();
    if (lance_ffi_scalar_index_stage_member_put(handle_.get(), storage_->get(),
        reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(), payload, &returned.value) != 0) {
      failure("Original scalar member result is unconfirmed");
    }
    return decode<proto::LanceScalarIndexMemberPutResult>(returned.bytes());
  }

  void verifyRetirement(const proto::LanceScalarIndexRetireRequest& request, const std::string& currentBinding) const {
    const auto bytes = request.SerializeAsString();
    if (!handle_ || currentBinding != binding_ || lance_ffi_scalar_index_stage_validate_retire(handle_.get(),
        reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size()) != 0) {
      failure("Original scalar retirement proof is unconfirmed");
    }
  }
  void retire() {
    if (!handle_) return;
    if (lance_ffi_scalar_index_stage_close(handle_.get()) != 0) {
      failure("Original scalar local stage drain is unconfirmed");
    }
    handle_.release(); // Native destroyed it only after actual cleanup.
  }
 private:
  struct Deleter {
    void operator()(LanceCScalarIndexStage* handle) const noexcept {
      if (handle && lance_ffi_scalar_index_stage_close(handle) != 0) {
        // Never report success or free a still-live SDK payload owner.
        PANGROVA_LOG(ERROR) << "original scalar local stage release is unconfirmed";
      }
    }
  };
  const std::string binding_;
  std::unique_ptr<LanceStorageContext> storage_;
  std::shared_ptr<resource::OrdinaryFileProviderSession> oss_;
  std::string result_;
  std::unique_ptr<LanceCScalarIndexStage, Deleter> handle_;
};

using ScalarStageSlot = resource::OriginalOwnedStageSlot<OriginalScalarInvocation, ScalarStage, Messages>;
ScalarStageSlot& slot() {
  static ScalarStageSlot owner;
  return owner;
}

proto::RuntimeCommandResponse prepare(const proto::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor) {
  const auto request = unpack<proto::LanceScalarIndexPrepareRequest>(command);
  const auto original = identity(request);
  if (!governor) throw std::runtime_error("Original scalar stage requires initialized Native resource owner");
  auto binding = localBinding(command, request);
  const auto bytes = slot().prepare(original, [&] {
    return std::make_unique<ScalarStage>(request, std::move(binding), *governor);
  });
  return success(decode<proto::LanceScalarIndexPrepareResult>(bytes));
}
proto::RuntimeCommandResponse member(const proto::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor) {
  const auto request = unpack<proto::LanceScalarIndexMemberPutRequest>(command);
  if (!request.has_original() || !governor) {
    throw std::invalid_argument("Original scalar member lacks its actual stage and Native resource owner");
  }
  const auto original = identity(request.original());
  const auto binding = localBinding(command, request.original());
  proto::LanceScalarIndexMemberPutResult result;
  slot().withStage(original, [&](ScalarStage& stage) { result = stage.put(request, binding, *governor); });
  return success(result);
}
proto::RuntimeCommandResponse observe(const proto::RuntimeCommand& command) {
  const auto request = unpack<proto::LanceScalarIndexObserveRequest>(command);
  if (!request.has_original() || request.object_read_budget_bytes() == 0) {
    throw std::invalid_argument("Original scalar observer lacks its actual separate read grant");
  }
  identity(request.original());
  const auto binding = localBinding(command, request.original());
  const auto bytes = request.SerializeAsString();
  Returned returned;
  if (request.original().accepted_source().dataset_uri().starts_with("oss://")) {
    withOssScalarOwners(request.original(), &request, binding, [&](auto slots, const auto&) {
      if (lance_ffi_oss_scalar_index_observe_from_joined(reinterpret_cast<const uint8_t*>(bytes.data()),
          bytes.size(), slots.data(), slots.size(), request.object_read_budget_bytes(), kDecodedBytes,
          &returned.value) != 0) failure("Original OSS BTree observation failed");
    });
  } else {
    const LanceStorageContext storage(binding);
    if (lance_ffi_scalar_index_observe(storage.get(), reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(),
        request.object_read_budget_bytes(), kDecodedBytes, &returned.value) != 0) {
      failure("Original independent scalar observation failed");
    }
  }
  const auto result = decode<proto::LanceScalarIndexObserveResult>(returned.bytes());
  const bool residual = request.original().has_sdk_residual_fragment();
  if (!result.sdk_joined() || result.complete_coverage() == residual ||
      result.has_residual_coverage_sha256() != residual ||
      (residual && !sha(result.residual_coverage_sha256()))) {
    throw std::runtime_error("Original scalar independent observation did not join or cover its population");
  }
  return success(result);
}

// One retained manifest from the actual original query owner. The private
// read route has no access to the local publication stage or provider PUT.
proto::RuntimeCommandResponse readPlan(const proto::RuntimeCommand& command) {
  const auto request = unpack<proto::LanceScalarIndexReadControlRequest>(command);
  if (!request.has_plan() || !request.has_catalog() || !request.has_security() ||
      request.execution_id().empty() || !request.has_execution_owner() || request.control_epoch() == 0 ||
      request.target_worker_id().empty() || !request.has_target_worker()) {
    throw std::invalid_argument("Scalar read planning requires its original retained query");
  }
  const auto& plan = request.plan();
  const auto& accepted = plan.accepted_snapshot();
  const auto& receipts = plan.manifest_only();
  if (!plan.has_accepted_snapshot() || !plan.has_manifest_only() || !plan.has_field_id() ||
      plan.field_id() < 0 || plan.deadline_epoch_ms() == 0 ||
      plan.metadata_budget_bytes() == 0 || plan.metadata_budget_bytes() > kMetadataBytes ||
      (plan.has_max_index_contributors() && plan.max_index_contributors() != 2 &&
          plan.max_index_contributors() != 3) ||
      accepted.size_bytes() == 0 || accepted.size_bytes() > plan.metadata_budget_bytes() ||
      !accepted.has_catalog() || accepted.catalog().SerializeAsString() != request.catalog().SerializeAsString() ||
      accepted.tenant_id() != request.security().tenant_id() || accepted.tenant_id().empty() ||
      accepted.exact_revision_scope_sha256().size() != 32 || !receipts.has_manifest() ||
      receipts.objects_size() != 0 || receipts.physical_projection_size() != 0 ||
      command.worker_local_storage_bindings_size() != 1) {
    throw std::invalid_argument("Scalar read planning differs from the original bounded manifest scope");
  }
  const auto bytes = resource::workerLocalStorage(command.worker_local_storage_bindings(), request.catalog(),
      request.security().tenant_id(), accepted.dataset_uri());
  proto::ObjectStoreExecutionBinding local;
  if (!local.ParseFromString(bytes) || local.has_s3() == local.has_oss()) {
    throw std::invalid_argument("Scalar read planning requires one original qualified provider");
  }
  const bool oss = local.has_oss();
  const bool multi = plan.has_max_index_contributors();
  const auto& scalarMarker = local.qualified_lance_scalar_read();
  const bool exactResidual = plan.exact_residual();
  if ((oss && (multi || exactResidual)) || (exactResidual && plan.max_index_contributors() != 2) ||
      (!oss && (!scalarMarker.scope_sha256().empty() || !scalarMarker.kms_key_id().empty() ||
                scalarMarker.server_side_encryption() != proto::OrdinaryOssWritePolicy::UNSPECIFIED)) ||
      scalarMarker.exact_contributors() != (oss ? 1u : plan.max_index_contributors()) ||
      exactResidual != scalarMarker.exact_residual() ||
      (multi || oss) != local.has_qualified_lance_scalar_read() ||
      ((multi || oss) && (!scalarMarker.GetReflection()->GetUnknownFields(scalarMarker).empty() ||
          !scalarMarker.task_sha256().empty() || !scalarMarker.selection_sha256().empty() ||
          scalarMarker.metadata_request_sha256() != sha256(request.SerializeAsString())))) {
    throw std::invalid_argument("Scalar metadata plan differs from the verified original Worker-local read profile");
  }
  LanceOriginalReadOwners::Factory factory;
  if (oss) {
    factory = resource::makeScopedLanceOssScalarReader(accepted, receipts.manifest(),
        std::make_shared<const proto::ObjectStoreExecutionBinding>(local), true);
  } else {
    factory = [&, storage = std::make_shared<const LanceStorageContext>(bytes)](const auto& original) {
      return openRetainedS3Reader(storage->get(), accepted, original, local, request.security().tenant_id());
    };
  }
  auto budget = std::make_shared<resource::TaskObjectReadBudget>(plan.metadata_budget_bytes(), accepted.tenant_id());
  auto lease = std::make_shared<resource::StorageReadLease>(budget,
      resource::StorageReadLease::Deadline::max(), 1, resource::kExactReadRangeBytes);
  const std::array<const proto::LanceReadObjectReceipt*, 1> manifest{&receipts.manifest()};
  const auto planBytes = plan.SerializeAsString();
  Returned returned;
  try {
    LanceOriginalReadOwners owners(accepted, manifest, local, request.security().tenant_id(),
        lease, plan.deadline_epoch_ms(), resource::StorageReadLease::Deadline::max(), std::move(factory),
        oss ? LanceOriginalReadOwners::OriginalRead::OssScalarPlan : LanceOriginalReadOwners::OriginalRead::S3);
    auto slots = owners.slots();
    const auto planRead = exactResidual ? lance_ffi_plan_exact_residual_scalar_index_read
        : plan.max_index_contributors() == 3 ? lance_ffi_plan_exact_three_scalar_index_read
        : multi ? lance_ffi_plan_exact_two_scalar_index_read : lance_ffi_plan_scalar_index_read;
    if (planRead(reinterpret_cast<const uint8_t*>(planBytes.data()), planBytes.size(),
        slots.data(), &returned.value) != 0) {
      failure("Original scalar metadata planning did not join");
    }
  } catch (...) {
    lease->revokeAndDrain();
    budget->stopAndDrain();
    throw;
  }
  lease->revokeAndDrain();
  budget->stopAndDrain();
  auto result = decode<proto::LanceScalarIndexReadPlanResult>(returned.bytes());
  if (!result.sdk_joined() || !result.has_accepted_snapshot() ||
      result.residual_coverage_sha256().size() != (exactResidual ? 32 : 0) ||
      (multi ? !result.segment_uuid().empty() || static_cast<uint32_t>(result.contributor_uuids_size()) != plan.max_index_contributors()
                : result.segment_uuid().size() != 16 || result.contributor_uuids_size() != 0) ||
      result.accepted_snapshot().SerializeAsString() != accepted.SerializeAsString()) {
    throw std::runtime_error("Scalar metadata result lacks its original joined manifest");
  }
  return success(result);
}

proto::RuntimeCommandResponse retire(const proto::RuntimeCommand& command) {
  const auto request = unpack<proto::LanceScalarIndexRetireRequest>(command);
  if (!request.has_observation() || !request.observation().has_original() || !request.has_observed() ||
      !sha(request.observation_response_sha256()) ||
      request.observation_response_sha256().digest() != sha256(request.observed().SerializeAsString()) ||
      !sha(request.observed().observe_request_sha256()) ||
      request.observed().observe_request_sha256().digest() != sha256(request.observation().SerializeAsString()) ||
      !sha(request.observation().prepare_response_sha256())) {
    throw std::invalid_argument("Original scalar retirement lacks exact durable observation facts");
  }
  const auto original = identity(request.observation().original());
  const auto binding = localBinding(command, request.observation().original());
  // The immutable observation/response digest identifies the actual prior
  // retirement independently of the current authenticated owner's deadline.
  const auto proof = request.observed().observe_request_sha256().digest()
      + request.observation_response_sha256().digest();
  const bool retired = slot().retireWithProof(original, proof,
      [&](ScalarStage& stage) { stage.verifyRetirement(request, binding); });
  proto::LanceScalarIndexRetireResult result;
  result.set_proposal_fingerprint(original.fingerprint);
  *result.mutable_prepare_response_sha256() = request.observation().prepare_response_sha256();
  *result.mutable_observation_response_sha256() = request.observation_response_sha256();
  result.set_sdk_retired(retired);
  return success(result);
}

}  // namespace

void NativeScalarIndexControl::activate() { slot().activate(); }
void NativeScalarIndexControl::drain() { slot().drain(); }

proto::RuntimeCommandResponse NativeScalarIndexControl::execute(
    const proto::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor) {
  try {
    if (command.has_attempt()) throw std::invalid_argument("Scalar control is not a generic task command");
    switch (command.command_type()) {
      case proto::RUNTIME_COMMAND_TYPE_PREPARE_LANCE_SCALAR_INDEX: return prepare(command, governor);
      case proto::RUNTIME_COMMAND_TYPE_OBSERVE_LANCE_SCALAR_INDEX: return observe(command);
      case proto::RUNTIME_COMMAND_TYPE_PUT_LANCE_SCALAR_INDEX_MEMBER: return member(command, governor);
      case proto::RUNTIME_COMMAND_TYPE_RETIRE_LANCE_SCALAR_INDEX: return retire(command);
      case proto::RUNTIME_COMMAND_TYPE_LANCE_SCALAR_INDEX_READ_PLAN: return readPlan(command);
      case proto::RUNTIME_COMMAND_TYPE_DRAIN_LANCE_SCALAR_INDEX_LOCAL: {
        // Only process-local JNI shutdown calls this; the existing HTTP
        // dataset service must never admit this command.
        if (command.has_payload() || command.has_attempt() || command.worker_local_storage_bindings_size() != 0) {
          throw std::invalid_argument("Scalar local drain is not a network command");
        }
        drain();
        proto::RuntimeCommandResponse result;
        result.set_success(true);
        return result;
      }
      default: throw std::invalid_argument("Unsupported original scalar index command");
    }
  } catch (const std::invalid_argument& error) {
    return failed(error, true);
  } catch (const std::exception& error) {
    return failed(error, false);
  }
}

}  // namespace pangrova::lance
