#include "lance/NativeRealtimeHistoryControl.h"

#include <chrono>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>

#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/FileContentIdentity.h"
#include "engine/resource/storage/lease/StorageReadLease.h"
#include "engine/resource/WorkerStorageAuthority.h"
#include "lance/LanceRetainedS3Reader.h"
#include "lance/LanceOriginalReadOwners.h"
#include "lance/LanceStorageContext.h"
#include "pangrova/protocol/v2/lance_realtime_control.pb.h"

namespace pangrova::jni {
namespace {
namespace pb = protocol::v2;
using namespace resource;
constexpr uint64_t kMetadataBytes = 8ULL * 1024 * 1024;
constexpr uint64_t kDecodedBytes = 64ULL * 1024 * 1024;
constexpr uint64_t kReadBytes = 256ULL * 1024 * 1024;
constexpr size_t kWireBytes = 2 * 1024 * 1024;

bool known(const google::protobuf::Message& value) {
  return value.GetReflection()->GetUnknownFields(value).empty();
}

void require(bool valid) {
  if (!valid) throw std::invalid_argument("Invalid original retained event history observation");
}

uint64_t nowMillis() {
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count());
}

std::string canonical(const google::protobuf::Message& value) {
  const auto size = value.ByteSizeLong();
  require(size > 0 && size <= kWireBytes);
  std::string bytes(size, '\0');
  google::protobuf::io::ArrayOutputStream stream(bytes.data(), static_cast<int>(size));
  google::protobuf::io::CodedOutputStream output(&stream);
  output.SetSerializationDeterministic(true);
  require(value.SerializeToCodedStream(&output) && !output.HadError());
  return bytes;
}

std::string digest(std::string_view bytes) {
  FileContentDigest hash;
  hash.append(bytes);
  return hash.finish().sha256;
}

pb::LanceRealtimeHistoryObserveRequest request(const pb::RuntimeCommand& command) {
  pb::LanceRealtimeHistoryObserveRequest value;
  require(known(command) && !command.has_attempt() && command.has_payload() &&
      known(command.payload()) && command.payload().value().size() <= kWireBytes &&
      command.payload().UnpackTo(&value) && known(value) && value.has_stage() &&
      value.stage().has_accepted_base() && value.stage().has_staged_fragment() &&
      value.has_manifest() && value.has_security() && known(value.security()) &&
      value.has_execution_owner() && value.has_target_worker() &&
      !value.execution_id().empty() && value.control_epoch() > 0 &&
      !value.target_worker_id().empty() && !value.target_worker().admission_domain_id().empty() &&
      !value.target_worker().incarnation_id().empty() && value.deadline_epoch_ms() > nowMillis() &&
      value.retention_until_epoch_ms() >= value.deadline_epoch_ms() &&
      value.metadata_bytes() > 0 && value.metadata_bytes() <= kMetadataBytes &&
      value.native_memory_bytes() > 0 && value.native_memory_bytes() <= kDecodedBytes &&
      value.physical_read_bytes() > 0 && value.physical_read_bytes() <= kReadBytes &&
      value.stage().rows() > 0 && value.stage().rows() <= 10'000 &&
      value.observed_members_size() + 2 <= 256 && command.worker_local_storage_bindings_size() == 1);
  const auto& accepted = value.stage().accepted_base();
  require(known(accepted) && accepted.has_catalog() && (accepted.version() == 2 || accepted.version() == 3) &&
      accepted.dataset_uri().starts_with("s3://") && accepted.exact_revision_scope_sha256().size() == 32 &&
      !value.security().principal().empty() && !value.security().tenant_id().empty() &&
      accepted.tenant_id() == value.security().tenant_id());
  return value;
}

struct Returned final {
  LanceCBuffer value{};
  ~Returned() { lance_ffi_buffer_free(value); }
  std::string bytes() const {
    require(value.data && value.len > 0 && value.len <= kWireBytes);
    return {reinterpret_cast<const char*>(value.data), value.len};
  }
};

struct ReadTask final {
  LanceCSelectedReadTask* handle = nullptr;
  ~ReadTask() {
    if (handle) (void)lance_ffi_selected_read_task_close(handle);
  }
  void close() {
    auto* current = handle;
    handle = nullptr;
    if (!current || lance_ffi_selected_read_task_close(current) != 0) {
      throw std::runtime_error("Original retained event SDK drain is unconfirmed");
    }
  }
};

pb::RuntimeCommandResponse failure(const std::exception& error, bool invalid) {
  pb::RuntimeCommandResponse response;
  auto* detail = response.mutable_error();
  detail->set_error_class(invalid ? pb::ERROR_CLASS_INVALID_REQUEST : pb::ERROR_CLASS_INTERNAL);
  detail->set_code(invalid ? "INVALID_REALTIME_HISTORY" : "REALTIME_HISTORY_UNCONFIRMED");
  detail->set_message(error.what());
  detail->set_failed_component("native-realtime-history");
  detail->set_retryable(false);
  return response;
}
}  // namespace

pb::RuntimeCommandResponse NativeRealtimeHistoryControl::observe(const pb::RuntimeCommand& command) {
  try {
    const auto original = request(command);
    const auto& accepted = original.stage().accepted_base();
    const auto& local = requireWorkerLocalStorage(command.worker_local_storage_bindings(), accepted.catalog(),
        original.security().tenant_id(), accepted.dataset_uri());
    require(local.has_s3() && !local.has_oss() && !local.has_ordinary_oss_write_policy() &&
        !local.has_qualified_lance_oss_blob_write() &&
        lance_ffi_abi_version() == PANGROVA_LANCE_C_FFI_ABI_VERSION);
    lance::LanceStorageContext storage(local.SerializeAsString());
    std::vector<const pb::LanceReadObjectReceipt*> members{
        &original.manifest(), &original.stage().staged_fragment()};
    for (const auto& member : original.observed_members()) {
      require(member.has_receipt());
      members.push_back(&member.receipt());
    }
    // Each actual joined native invocation consumes the remaining original
    // read grant. Its real reservation counter is returned to the same host.
    auto budget = std::make_shared<TaskObjectReadBudget>(original.physical_read_bytes());
    const auto until = StorageReadLease::Deadline::max();
    auto lease = std::make_shared<StorageReadLease>(budget, until, 1, kExactReadRangeBytes);
    const auto wire = canonical(original);
    Returned output;
    pb::LanceRealtimeHistoryObserveResult result;
    try {
      {
        lance::LanceOriginalReadOwners owners(accepted, members, local, original.security().tenant_id(),
            lease, original.deadline_epoch_ms(), until, [&](const auto& receipt) {
              return lance::openRetainedS3Reader(storage.get(), accepted, receipt, local,
                  original.security().tenant_id());
            });
        ReadTask task;
        task.handle = lance_ffi_selected_read_task_open(original.deadline_epoch_ms(), original.stage().rows(),
            original.metadata_bytes(), original.native_memory_bytes());
        require(task.handle != nullptr);
        auto slots = owners.slots();
        if (lance_ffi_realtime_history_observe(task.handle,
            reinterpret_cast<const uint8_t*>(wire.data()), wire.size(), slots.data(), slots.size(), &output.value) != 0) {
          throw std::runtime_error("Official retained event dependency observation is unconfirmed");
        }
        task.close();
      }
      const auto bytes = output.bytes();
      require(result.ParseFromString(bytes) && known(result) && result.request_sha256() == digest(wire) &&
          result.requested_physical_read_bytes() == 0 && result.immutable_retention_until_epoch_ms() == 0);
      if (result.complete()) {
        require(result.requirements_size() == 0 && result.has_physical_cohort_sha256() &&
            result.members_size() == original.observed_members_size() && result.members_size() > 0);
        for (int i = 0; i < result.members_size(); ++i) {
          require(canonical(result.members(i)) == canonical(original.observed_members(i)));
        }
      } else {
        require(result.requirements_size() > 0 && result.members_size() == 0 &&
            !result.has_physical_cohort_sha256());
      }
    } catch (...) {
      lease->revokeAndDrain();
      throw;
    }
    lease->revokeAndDrain();
    require(original.deadline_epoch_ms() > nowMillis() &&
        budget->requestedBytes() <= original.physical_read_bytes());
    result.set_requested_physical_read_bytes(budget->requestedBytes());
    pb::RuntimeCommandResponse response;
    response.set_success(true);
    response.mutable_payload()->PackFrom(result);
    return response;
  } catch (const std::invalid_argument& error) {
    return failure(error, true);
  } catch (const std::exception& error) {
    return failure(error, false);
  }
}

}  // namespace pangrova::jni
