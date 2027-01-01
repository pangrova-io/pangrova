#include "lance/NativeRealtimeEventControl.h"
#include "lance/LanceClosureProfile.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>

#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/OrdinaryFileProviderSession.h"
#include "engine/resource/storage/lease/StorageReadLease.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/FileContentIdentity.h"
#include "engine/resource/storage/lease/ScopedVersionReadLease.h"
#include "engine/resource/TaskReadBuffer.h"
#include "engine/resource/WorkerStorageAuthority.h"
#include "lance/LanceRetainedS3Reader.h"
#include "engine/velox/memory/VeloxMemoryGovernor.h"
#include "lance/LanceStorageContext.h"
#include "lance/LanceOriginalReadOwners.h"
#include "pangrova/protocol/v2/lance_realtime_control.pb.h"
#include "pangrova/protocol/v2/runtime.pb.h"

namespace pangrova::jni {
namespace {
namespace pb = protocol::v2;
using namespace resource;
constexpr uint64_t kMaximumFragment = 16ULL * 1024 * 1024;
constexpr uint64_t kMaximumMemory = 64ULL * 1024 * 1024;
constexpr uint64_t kMaximumReadGrant = 256ULL * 1024 * 1024;
constexpr size_t kMaximumControlBytes = 64 * 1024;

bool known(const google::protobuf::Message& message) {
  return message.GetReflection()->GetUnknownFields(message).empty();
}

uint64_t nowMillis() {
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count());
}

void require(bool valid, const char* message = "Invalid original realtime event control") {
  if (!valid) throw std::invalid_argument(message);
}

std::string digest(std::string_view value) {
  FileContentDigest checksum;
  checksum.append(value);
  return checksum.finish().sha256;
}

std::string hex(std::string_view bytes) {
  static constexpr char digits[] = "0123456789abcdef";
  std::string result;
  result.reserve(bytes.size() * 2);
  for (const unsigned char value : bytes) {
    result.push_back(digits[value >> 4]);
    result.push_back(digits[value & 15]);
  }
  return result;
}

template <typename Request>
Request unpack(const pb::RuntimeCommand& command) {
  Request request;
  require(known(command) && !command.has_attempt() && command.has_payload() &&
      known(command.payload()) && command.payload().value().size() <= kMaximumControlBytes &&
      command.payload().UnpackTo(&request) && known(request));
  return request;
}

template <typename Result>
pb::RuntimeCommandResponse success(const Result& result) {
  pb::RuntimeCommandResponse response;
  response.set_success(true);
  response.mutable_payload()->PackFrom(result);
  return response;
}

pb::RuntimeCommandResponse failure(const std::exception& error, bool invalid) {
  pb::RuntimeCommandResponse response;
  auto* detail = response.mutable_error();
  detail->set_error_class(invalid ? pb::ERROR_CLASS_INVALID_REQUEST : pb::ERROR_CLASS_INTERNAL);
  detail->set_code(invalid ? "INVALID_REALTIME_EVENT_CONTROL" : "REALTIME_EVENT_CONTROL_UNCONFIRMED");
  detail->set_message(error.what());
  detail->set_failed_component("native-realtime-event-control");
  detail->set_retryable(false);
  return response;
}

void requireBase(const pb::AcceptedSourceSnapshotRef& accepted, const pb::SecurityContext& security,
    const std::string& workerId, const pb::WorkerExecutionIdentity& worker, uint64_t deadline) {
  require(known(accepted) && accepted.has_catalog() && known(accepted.catalog()) && known(security) &&
      known(worker) && !workerId.empty() && !worker.admission_domain_id().empty() &&
      !worker.incarnation_id().empty() && deadline > nowMillis() &&
      !security.tenant_id().empty() && !security.principal().empty() &&
      accepted.tenant_id() == security.tenant_id() && accepted.version() > 0 &&
      accepted.exact_revision_scope_sha256().size() == 32 &&
      accepted.has_manifest_sha256() && accepted.manifest_sha256().algorithm() == pb::Checksum::ALGORITHM_SHA256 &&
      accepted.manifest_sha256().digest().size() == 32);
}

void requirePublication(const pb::LanceRealtimeEventPublishRequest& request) {
  const auto& output = request.output();
  const auto& fragment = request.stage();
  const auto& accepted = output.accepted_base();
  const auto& attempt = fragment.attempt();
  const auto& owner = request.current_owner();
  const auto& revision = fragment.original_revision();
  require(request.has_output() && known(output) && output.has_accepted_base() && request.has_stage() &&
      known(fragment) && !fragment.empty() && fragment.has_attempt() && known(attempt) &&
      request.has_current_owner() && known(owner) && !owner.owner_id().empty() &&
      !owner.owner_incarnation().empty() && owner.fencing_token() >= attempt.fencing_token() &&
      request.control_epoch() >= attempt.control_epoch() && !request.execution_id().empty() &&
      request.execution_id() == attempt.query_or_job_id() && !attempt.task_id().empty() &&
      request.commit_fingerprint().size() == 32 &&
      output.allocation_id() == fragment.allocation_id() && !output.allocation_id().empty() &&
      !output.event_store_incarnation().empty() && output.event_store_incarnation().size() <= 1024 &&
      output.event_store_incarnation().find('\0') == std::string::npos &&
      output.authorization_scope_sha256().size() == 32 &&
      !output.qualified_target().empty() && !output.checkpoint_id().empty() &&
      fragment.canonical_request_sha256().size() == 32 && fragment.content_sha256().size() == 32 &&
      fragment.shard_id().size() == 16 && fragment.rows() > 0 && !fragment.source_provider().empty() &&
      !fragment.source_incarnation().empty() && !fragment.topic().empty() && fragment.partition() >= 0 &&
      fragment.first_offset() >= 0 && fragment.last_offset_exclusive() > fragment.first_offset() &&
      fragment.has_original_revision() && validExactObjectRevisionEnvelope(revision) &&
      revision.provider() == pb::ExactObjectRevisionRef::PROVIDER_S3 &&
      revision.scope_sha256() == accepted.exact_revision_scope_sha256() &&
      revision.size_bytes() > 0 && revision.size_bytes() <= kMaximumFragment &&
      request.original_object_read_bytes() >= revision.size_bytes() &&
      request.original_object_read_bytes() <= kMaximumReadGrant &&
      request.native_memory_bytes() >= revision.size_bytes() &&
      request.native_memory_bytes() <= kMaximumMemory &&
      ((request.retained_shard_version() == 0 && request.retained_writer_epoch() == 0) ||
          (request.retained_shard_version() > 0 && request.retained_writer_epoch() > 0)));
  const auto path = "_pangrova/realtime-staging/" + output.allocation_id() + "/attempt-" +
      hex(fragment.canonical_request_sha256()) + "/fragment-" + hex(fragment.content_sha256()) + ".arrow";
  require(fragment.relative_path() == path);
}

pb::LanceReadObjectReceipt originalMember(const pb::RealtimeEventStageReceipt& fragment) {
  pb::LanceReadObjectReceipt original;
  original.set_relative_path(fragment.relative_path());
  original.mutable_revision()->CopyFrom(fragment.original_revision());
  original.mutable_content_sha256()->set_algorithm(pb::Checksum::ALGORITHM_SHA256);
  original.mutable_content_sha256()->set_digest(fragment.content_sha256());
  return original;
}

void readOriginal(const pb::LanceRealtimeEventPublishRequest& request,
    const pb::ObjectStoreExecutionBinding& local, const lance::LanceStorageContext& storage,
    TaskReadBuffer& buffer) {
  const auto& accepted = request.output().accepted_base();
  auto original = originalMember(request.stage());
  auto budget = std::make_shared<TaskObjectReadBudget>(request.original_object_read_bytes());
  auto until = StorageReadLease::Deadline::max();
  auto lease = std::make_shared<StorageReadLease>(budget, until, 1, kExactReadRangeBytes);
  try {
    auto reader = ScopedVersionReadLease::openRetained(original.revision(), lease,
        request.deadline_epoch_ms(), until, [&](const auto& version) {
          require(version.SerializeAsString() == original.revision().SerializeAsString());
          return lance::openRetainedS3Reader(storage.get(), accepted, original, local, request.security().tenant_id());
        });
    const auto observed = reader.statExact(until);
    require(observed.version == original.revision().version_id() && observed.size == buffer.size());
    FileContentDigest checksum;
    for (size_t cursor = 0; cursor < buffer.size();) {
      size_t count = std::min(buffer.size() - cursor, static_cast<size_t>(kExactReadRangeBytes));
      auto destination = std::span(reinterpret_cast<uint8_t*>(buffer.data() + cursor), count);
      const auto status = reader.readAt(cursor, destination, until);
      if (status != RangeStatus::OK) throw ScopedRangeReadError(status);
      checksum.append(std::string_view(buffer.data() + cursor, count));
      cursor += count;
    }
    const auto actual = checksum.finish();
    require(actual.size == buffer.size() && actual.sha256 == request.stage().content_sha256());
    reader.requireActive(until);
  } catch (...) {
    lease->revokeAndDrain();
    throw;
  }
  lease->revokeAndDrain();
}

void requireSdk(int32_t code) {
  if (code != 0) throw std::runtime_error("Official realtime event SDK operation remains unconfirmed");
}

// One full proof of both original receipts plus one cumulative range grant
// shared by all publication lookups. Store observation only needs the proof.
template <typename Request, typename Operation>
void withEventBase(const Request& request, const pb::AcceptedSourceSnapshotRef& accepted,
    const pb::ObjectStoreExecutionBinding& local, const lance::LanceStorageContext& storage,
    bool publication, Operation operation) {
  require(lance_ffi_abi_version() == PANGROVA_LANCE_C_FFI_ABI_VERSION);
  const auto wire = accepted.SerializeAsString();
  LanceCRealtimeEventBase base{};
  base.accepted_base = reinterpret_cast<const uint8_t*>(wire.data());
  base.accepted_base_len = wire.size();
  if (accepted.version() == 2) {
    require(!request.has_merged_base());
    operation(base);
    return;
  }
  const auto& merged = request.merged_base();
  require(accepted.version() == 3 && request.has_merged_base() && known(merged) &&
      merged.has_manifest() && merged.has_data() && known(merged.manifest()) && known(merged.data()) &&
      accepted.size_bytes() <= 8ULL * 1024 * 1024 && merged.data().revision().size_bytes() > 0 &&
      merged.data().revision().size_bytes() <= kMaximumMemory);
  const auto bytes = merged.SerializeAsString();
  base.merged = reinterpret_cast<const uint8_t*>(bytes.data());
  base.merged_len = bytes.size();
  base.read_bytes = accepted.size_bytes() + merged.data().revision().size_bytes() +
      (publication ? kExactReadRangeBytes : 0);
  auto budget = std::make_shared<TaskObjectReadBudget>(base.read_bytes);
  const std::array<const pb::LanceReadObjectReceipt*, 2> members{&merged.manifest(), &merged.data()};
  auto until = StorageReadLease::Deadline::max();
  auto lease = std::make_shared<StorageReadLease>(budget, until, 1, kExactReadRangeBytes);
  try {
    lance::LanceOriginalReadOwners owners(accepted, members, local, request.security().tenant_id(),
        lease, request.deadline_epoch_ms(), until, [&](const auto& member) {
          return lance::openRetainedS3Reader(storage.get(), accepted, member, local, request.security().tenant_id());
        });
    auto slots = owners.slots();
    base.owners = slots.data();
    base.owner_count = slots.size();
    operation(base);
  } catch (...) {
    lease->revokeAndDrain();
    throw;
  }
  lease->revokeAndDrain();
}

}  // namespace

pb::RuntimeCommandResponse NativeRealtimeEventControl::observe(const pb::RuntimeCommand& command) {
  try {
    const auto request = unpack<pb::LanceRealtimeEventStoreObserveRequest>(command);
    require(request.has_accepted_base() && request.has_security() && request.has_target_worker() &&
        !request.write_authorization_scope().empty() && request.write_authorization_scope().size() <= kMaximumControlBytes);
    const auto& accepted = request.accepted_base();
    requireBase(accepted, request.security(), request.target_worker_id(), request.target_worker(),
        request.deadline_epoch_ms());
    const auto& local = requireWorkerLocalStorage(command.worker_local_storage_bindings(), accepted.catalog(),
        request.security().tenant_id(), accepted.dataset_uri());
    lance::LanceStorageContext storage(local.SerializeAsString());
    LanceCBuffer observed{};
    withEventBase(request, accepted, local, storage, false,
        [&](const auto& base) { requireSdk(lance_ffi_realtime_event_store_observe(storage.get(), &base, &observed)); });
    try {
      require(observed.data && observed.len > 0 && observed.len <= 1024 && request.deadline_epoch_ms() > nowMillis());
      pb::LanceRealtimeEventStoreObserveResult result;
      result.set_request_sha256(digest(request.SerializeAsString()));
      result.set_event_store_incarnation(reinterpret_cast<const char*>(observed.data), observed.len);
      auto response = success(result);
      lance_ffi_buffer_free(observed);
      return response;
    } catch (...) {
      lance_ffi_buffer_free(observed);
      throw;
    }
  } catch (const std::invalid_argument& error) {
    return failure(error, true);
  } catch (const std::exception& error) {
    return failure(error, false);
  }
}

namespace {
constexpr uint64_t kInitializationMetadataBytes = 8ULL * 1024 * 1024;

void requireInitializationPreparation(const pb::PrepareRealtimeEventInitializationRequest& request) {
  const auto& source = request.source();
  const auto& accepted = source.accepted_snapshot();
  require(pangrova::lance::closure_profile::legacy(accepted) && pangrova::lance::closure_profile::legacy(source.exact_receipts()),
      "Extent-pack snapshot cannot initialize a legacy realtime event");
  const auto& owner = request.execution_owner();
  require(request.has_catalog() && request.has_security() && request.has_source() &&
      source.has_accepted_snapshot() && source.has_exact_receipts() && source.has_intent() &&
      known(source) && known(source.exact_receipts()) && known(source.intent()) &&
      accepted.catalog().SerializeAsString() == request.catalog().SerializeAsString() &&
      accepted.version() == 1 && source.exact_receipts().complete_data_objects() == 0 &&
      source.exact_receipts().objects_size() == 0 && request.has_base_transaction() &&
      request.has_target_worker() && request.has_execution_owner() && known(owner) &&
      !request.execution_id().empty() && !owner.owner_id().empty() && !owner.owner_incarnation().empty() &&
      owner.fencing_token() > 0 && request.control_epoch() > 0 &&
      request.stage_bytes() >= source.metadata_budget_bytes() &&
      request.stage_bytes() <= kInitializationMetadataBytes);
}

void requireInitializationReceipt(const pb::AcceptedSourceSnapshotRef& accepted,
    const pb::LanceReadObjectReceipt& receipt, const pb::ObjectStoreExecutionBinding& local,
    const std::string& tenant) {
  require(known(receipt) && receipt.has_revision() && receipt.has_content_sha256() &&
      receipt.content_sha256().algorithm() == pb::Checksum::ALGORITHM_SHA256 &&
      receipt.content_sha256().digest().size() == 32 && receipt.revision().size_bytes() > 0 &&
      receipt.revision().size_bytes() <= kInitializationMetadataBytes);
  const auto& revision = receipt.revision();
  require(revision.scope_sha256() == accepted.exact_revision_scope_sha256() &&
      revision.provider() == ordinaryFileProvider(local) && validExactObjectRevisionEnvelope(revision));
  const auto uri = accepted.dataset_uri() + "/" + receipt.relative_path();
  const auto catalog = accepted.catalog().SerializeAsString();
  (void)requireOrdinaryFileRoute({revision.provider(), uri, revision.object_key(),
      accepted.exact_revision_scope_sha256(), catalog, accepted.dataset_uri(),
      ExactObjectRouteProfile::ManagedSource}, local, tenant);
}

// Both independent operations consume only their own existing immutable
// metadata receipts through the operation-owned physical provider callbacks.
// The SDK receives no general object-store credential or write authority.
template <std::size_t Count, typename Operation>
void joinedInitialization(const pb::AcceptedSourceSnapshotRef& accepted,
    const pb::ObjectStoreExecutionBinding& local, const std::string& tenant, uint64_t deadline,
    const std::array<const pb::LanceReadObjectReceipt*, Count>& members, Operation operation) {
  static_assert(Count == 2 || Count == 3);
  uint64_t readBytes = 0;
  for (const auto* member : members) {
    requireInitializationReceipt(accepted, *member, local, tenant);
    // Account for the full source/sidecar digest, independent SDK manifest
    // and inline transaction reads, and private stage copy. Each receipt
    // remains at most 8 MiB, and at most three distinct receipts are read.
    constexpr uint64_t kMaximumMetadataPasses = 8;
    readBytes += member->revision().size_bytes() * kMaximumMetadataPasses;
  }
  require(readBytes > 0 && readBytes <= kMaximumReadGrant);
  const auto& root = accepted.dataset_uri();
  const auto& scope = accepted.exact_revision_scope_sha256();
  auto session = std::make_shared<const OrdinaryFileProviderSession>(local, accepted.catalog(),
      root, scope, tenant, root + "/" + members.front()->relative_path());
  auto budget = std::make_shared<TaskObjectReadBudget>(readBytes);
  auto lease = std::make_shared<StorageReadLease>(budget, StorageReadLease::Deadline::max(),
      1, kExactReadRangeBytes);
  try {
    lance::LanceOriginalReadOwners owners(accepted.catalog(), root, scope, members, local, tenant,
        lease, deadline, StorageReadLease::Deadline::max(),
        [session, root](const pb::LanceReadObjectReceipt& member) {
          return session->openVersion(root + "/" + member.relative_path(), member.revision());
        });
    auto slots = owners.slots();
    operation(slots);
  } catch (...) {
    lease->revokeAndDrain();
    budget->stopAndDrain();
    throw;
  }
  lease->revokeAndDrain();
  budget->stopAndDrain();
}

template <typename Result>
Result initializationResult(LanceCBuffer& result) {
  try {
    Result response;
    require(result.data && result.len > 0 && result.len <= kInitializationMetadataBytes + kMaximumControlBytes &&
        response.ParseFromArray(result.data, static_cast<int>(result.len)) && known(response));
    lance_ffi_buffer_free(result);
    result = {};
    return response;
  } catch (...) {
    lance_ffi_buffer_free(result);
    result = {};
    throw;
  }
}
}  // namespace

pb::RuntimeCommandResponse NativeRealtimeEventControl::prepareInitialization(
    const pb::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor) {
  try {
    const auto request = unpack<pb::PrepareRealtimeEventInitializationRequest>(command);
    requireInitializationPreparation(request);
    const auto& accepted = request.source().accepted_snapshot();
    requireBase(accepted, request.security(), request.target_worker_id(), request.target_worker(),
        request.deadline_epoch_ms());
    require(governor && governor->spillEnabled() && !governor->spillDirectory().empty() &&
        std::filesystem::path(governor->spillDirectory()).is_absolute() &&
        (governor->maxSpillBytes() <= 0 ||
         request.stage_bytes() <= static_cast<uint64_t>(governor->maxSpillBytes())) &&
        lance_ffi_abi_version() == PANGROVA_LANCE_C_FFI_ABI_VERSION);
    const auto& local = requireWorkerLocalStorage(command.worker_local_storage_bindings(), accepted.catalog(),
        request.security().tenant_id(), accepted.dataset_uri());
    const std::array members{&request.source().exact_receipts().manifest(), &request.base_transaction()};
    const auto wire = request.SerializeAsString();
    LanceCBuffer output{};
    joinedInitialization(accepted, local, request.security().tenant_id(), request.deadline_epoch_ms(), members,
        [&](std::span<LanceCJoinedReadOwner> slots) {
          requireSdk(lance_ffi_prepare_realtime_event_initialization(
              reinterpret_cast<const uint8_t*>(wire.data()), wire.size(), governor->spillDirectory().c_str(),
              slots.data(), slots.size(), &output));
        });
    const auto result = initializationResult<pb::PrepareRealtimeEventInitializationResult>(output);
    require(result.sdk_joined() && result.new_version() == 2 && result.has_candidate() &&
        result.manifest_sha256().SerializeAsString() == accepted.manifest_sha256().SerializeAsString() &&
        !result.event_store_incarnation().empty() && request.deadline_epoch_ms() > nowMillis());
    return success(result);
  } catch (const std::invalid_argument& error) {
    return failure(error, true);
  } catch (const std::exception& error) {
    return failure(error, false);
  }
}

pb::RuntimeCommandResponse NativeRealtimeEventControl::observeInitialization(const pb::RuntimeCommand& command) {
  try {
    const auto request = unpack<pb::ObserveRealtimeEventInitializationRequest>(command);
    require(request.has_preparation() && request.has_execution_owner() && request.has_target_worker() &&
        request.has_candidate_manifest() && request.has_candidate_transaction() &&
        request.has_joined_response_sha256() && request.joined_response_sha256().digest().size() == 32 &&
        !request.event_store_incarnation().empty());
    const auto& original = request.preparation();
    requireInitializationPreparation(original);
    const auto& accepted = original.source().accepted_snapshot();
    requireBase(accepted, original.security(), request.target_worker_id(), request.target_worker(),
        request.deadline_epoch_ms());
    require(lance_ffi_abi_version() == PANGROVA_LANCE_C_FFI_ABI_VERSION);
    const auto& local = requireWorkerLocalStorage(command.worker_local_storage_bindings(), accepted.catalog(),
        original.security().tenant_id(), accepted.dataset_uri());
    const std::array members{&original.source().exact_receipts().manifest(), &request.candidate_manifest(),
        &request.candidate_transaction()};
    const auto wire = request.SerializeAsString();
    LanceCBuffer output{};
    joinedInitialization(accepted, local, original.security().tenant_id(), request.deadline_epoch_ms(), members,
        [&](std::span<LanceCJoinedReadOwner> slots) {
          requireSdk(lance_ffi_observe_realtime_event_initialization(
              reinterpret_cast<const uint8_t*>(wire.data()), wire.size(), slots.data(), slots.size(), &output));
        });
    const auto result = initializationResult<pb::ObserveRealtimeEventInitializationResult>(output);
    require(result.sdk_joined() && result.version() == 2 &&
        result.joined_response_sha256().SerializeAsString() == request.joined_response_sha256().SerializeAsString() &&
        result.event_store_incarnation() == request.event_store_incarnation() && request.deadline_epoch_ms() > nowMillis());
    return success(result);
  } catch (const std::invalid_argument& error) {
    return failure(error, true);
  } catch (const std::exception& error) {
    return failure(error, false);
  }
}

pb::RuntimeCommandResponse NativeRealtimeEventControl::publish(
    const pb::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor) {
  try {
    const auto request = unpack<pb::LanceRealtimeEventPublishRequest>(command);
    require(governor && request.has_security() && request.has_target_worker());
    requirePublication(request);
    const auto& accepted = request.output().accepted_base();
    requireBase(accepted, request.security(), request.target_worker_id(), request.target_worker(),
        request.deadline_epoch_ms());
    const auto& local = requireWorkerLocalStorage(command.worker_local_storage_bindings(), accepted.catalog(),
        request.security().tenant_id(), accepted.dataset_uri());
    lance::LanceStorageContext storage(local.SerializeAsString());
    const auto& fragment = request.stage();
    const auto uri = accepted.dataset_uri() + "/" + fragment.relative_path();
    requireRetainedExactObjectRoute(fragment.original_revision(), uri, accepted.catalog(), accepted.dataset_uri(),
        ExactObjectRouteProfile::ManagedSource, local, request.security().tenant_id());
    auto pool = governor->veloxMemoryManager()->addLeafPool("original-realtime-event-fragment");
    TaskReadBuffer bytes(pool, fragment.original_revision().size_bytes());
    readOriginal(request, local, storage, bytes);
    require(request.deadline_epoch_ms() > nowMillis());
    LanceCRealtimeEventOptions options{};
    options.event_store_incarnation = request.output().event_store_incarnation().c_str();
    std::copy_n(fragment.shard_id().data(), sizeof(options.shard), options.shard);
    std::copy_n(fragment.content_sha256().data(), sizeof(options.fragment_sha256), options.fragment_sha256);
    options.native_memory_bytes = request.native_memory_bytes();
    options.expected_rows = static_cast<uint64_t>(fragment.rows());
    options.first_offset = fragment.first_offset();
    options.last_offset_exclusive = fragment.last_offset_exclusive();
    options.retained_shard_version = request.retained_shard_version();
    options.retained_writer_epoch = request.retained_writer_epoch();
    options.deadline_epoch_ms = request.deadline_epoch_ms();
    LanceCRealtimeEventReceipt actual{};
    withEventBase(request, accepted, local, storage, true,
        [&](const auto& base) {
          options.base = &base;
          requireSdk(lance_ffi_realtime_events_publish(storage.get(), &options,
              reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(), &actual));
        });
    // A late joined SDK result is still a durable fact, but is not a successful current owner operation.
    require(request.deadline_epoch_ms() > nowMillis() && actual.base_version == accepted.version() &&
        actual.shard_version > 0 && actual.writer_epoch > 0 && actual.matched_rows == fragment.rows() &&
        actual.inserted_rows <= actual.matched_rows &&
        (request.retained_shard_version() == 0 || (actual.shard_version == request.retained_shard_version() &&
            actual.writer_epoch == request.retained_writer_epoch() && actual.inserted_rows == 0)) &&
        fragment.content_sha256() ==
            std::string_view(reinterpret_cast<const char*>(actual.fragment_sha256), sizeof(actual.fragment_sha256)));
    pb::LanceRealtimeEventPublishResult result;
    result.set_request_sha256(digest(request.SerializeAsString()));
    result.set_fragment_sha256(fragment.content_sha256());
    result.set_base_version(actual.base_version);
    result.set_shard_version(actual.shard_version);
    result.set_writer_epoch(actual.writer_epoch);
    result.set_matched_rows(actual.matched_rows);
    result.set_inserted_rows(actual.inserted_rows);
    return success(result);
  } catch (const std::invalid_argument& error) {
    return failure(error, true);
  } catch (const std::exception& error) {
    return failure(error, false);
  }
}

}  // namespace pangrova::jni
