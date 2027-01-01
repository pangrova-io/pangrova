#include "lance/NativeRealtimeMergeControl.h"

#include <array>
#include <chrono>
#include <filesystem>
#include <istream>
#include <memory>
#include <optional>
#include <streambuf>
#include <vector>

#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/OriginalOwnedStageSlot.h"
#include "engine/resource/PreparedArtifactPayload.h"
#include "engine/resource/storage/lease/StorageReadLease.h"
#include "engine/resource/WorkerStorageAuthority.h"
#include "engine/resource/s3/S3ScopedArtifactStorage.h"
#include "lance/LanceRetainedS3Reader.h"
#include "engine/velox/memory/VeloxMemoryGovernor.h"
#include "lance/LanceOriginalReadOwners.h"
#include "lance/LanceRealtimeMergeStage.h"
#include "lance/LanceStorageContext.h"
#include "velox/common/memory/MemoryPool.h"

namespace pangrova::lance {
namespace {
namespace pb = protocol::v2;
using namespace resource;
using Plan = pb::LanceRealtimeMergePlan;
using Request = pb::LanceRealtimeMergeRequest;
using Stage = LanceRealtimeMergeStage;
constexpr uint64_t kMiB = 1ULL << 20;

void require(bool valid) {
  if (!valid) throw std::invalid_argument("Invalid original realtime merge operation");
}

bool expired(const Plan& plan) {
  const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count();
  return plan.deadline_epoch_ms() <= static_cast<uint64_t>(now);
}

void current(const Plan& plan) {
  require(!expired(plan));
}

std::string digest(std::string_view bytes) {
  FileContentDigest hash;
  hash.append(bytes);
  return hash.finish().sha256;
}

void checksum(pb::Checksum* dest, std::string bytes) {
  dest->set_algorithm(pb::Checksum::ALGORITHM_SHA256);
  dest->set_digest(std::move(bytes));
}

const pb::AcceptedSourceSnapshotRef& source(const Plan& plan) {
  return plan.selection().stage().accepted_base();
}

const pb::ObjectStoreExecutionBinding& binding(const pb::RuntimeCommand& command, const Plan& plan) {
  const auto& base = source(plan);
  require(base.version() == 2 && base.dataset_uri().starts_with("s3://") &&
      !plan.security().principal().empty() && !plan.security().tenant_id().empty() &&
      plan.security().tenant_id() == base.tenant_id() && base.exact_revision_scope_sha256().size() == 32 &&
      !plan.execution_id().empty() && plan.has_execution_owner() && plan.control_epoch() > 0 &&
      !plan.target_worker_id().empty() && !plan.target_worker().incarnation_id().empty() &&
      !plan.target_worker().admission_domain_id().empty() && command.worker_local_storage_bindings_size() == 1 &&
      plan.committed_fingerprint().size() == 32 &&
      plan.committed_fingerprint() == plan.selection().stage().commit_fingerprint() &&
      plan.selection().members_size() > 0 && plan.selection().members_size() <= 251 &&
      plan.selection().stage().rows() > 0 && plan.selection().stage().rows() <= 10'000 &&
      plan.metadata_bytes() > 0 && plan.metadata_bytes() <= 8 * kMiB &&
      plan.native_memory_bytes() > 0 && plan.native_memory_bytes() <= 64 * kMiB &&
      plan.physical_read_bytes() > 0 && plan.physical_read_bytes() <= 256 * kMiB &&
      plan.observation_bytes() > 0 && plan.observation_bytes() <= 512 * kMiB &&
      plan.data_bytes() > 0 && plan.data_bytes() <= kMaximumPreparedArtifactBytes);
  const auto& local = requireWorkerLocalStorage(command.worker_local_storage_bindings(),
      base.catalog(), base.tenant_id(), base.dataset_uri());
  require(local.has_s3() && !local.has_oss() && !local.has_ordinary_oss_write_policy() &&
      !local.has_qualified_lance_oss_blob_write());
  return local;
}

struct Task {
  LanceCSelectedReadTask* handle;
  ~Task() { if (handle) (void)lance_ffi_selected_read_task_close(handle); }
  void join() {
    if (lance_ffi_selected_read_task_close(std::exchange(handle, nullptr)) != 0) {
      throw std::runtime_error("Realtime merge SDK drain is unconfirmed");
    }
  }
};

// Never resolve provider names or latest versions here. The observer obtains
// a distinct task, exact joined owners and a separate output read grant.
template <typename Operation>
uint64_t joined(const Request& request, const pb::ObjectStoreExecutionBinding& local, Operation&& operation) {
  const auto& plan = request.plan();
  const auto& selection = plan.selection();
  const auto& base = source(plan);
  const auto& observation = request.observe();
  LanceStorageContext storage(local.SerializeAsString());
  std::vector<const pb::LanceReadObjectReceipt*> members{
      &selection.manifest(), &selection.stage().staged_fragment()};
  for (const auto& member : selection.members()) members.push_back(&member.receipt());
  if (request.has_observe()) {
    members.insert(members.end(), {&observation.manifest(), &observation.transaction(), &observation.data()});
  }
  auto budget = std::make_shared<TaskObjectReadBudget>(plan.physical_read_bytes() +
      (request.has_observe() ? plan.observation_bytes() : 0), base.tenant_id());
  const auto until = StorageReadLease::Deadline::max();
  auto lease = std::make_shared<StorageReadLease>(budget, until, 1, kExactReadRangeBytes);
  const auto wire = selection.SerializeAsString();
  const auto intent = plan.intent().SerializeAsString();
  LanceCRealtimeMergeInput input{Stage::slice(wire), Stage::slice(intent), {},
      plan.physical_read_bytes(), plan.data_bytes(), plan.observation_bytes()};
  std::copy(plan.committed_fingerprint().begin(), plan.committed_fingerprint().end(), input.committed);
  try {
    LanceOriginalReadOwners owners(base, members, local, base.tenant_id(), lease,
        plan.deadline_epoch_ms(), until, [&](const auto& receipt) {
          return openRetainedS3Reader(storage.get(), base, receipt, local, base.tenant_id());
        });
    Task task{lance_ffi_selected_read_task_open(plan.deadline_epoch_ms(), selection.stage().rows(),
        plan.metadata_bytes(), plan.native_memory_bytes())};
    require(task.handle != nullptr);
    operation(*task.handle, input, owners.slots());
    task.join();
  } catch (...) {
    lease->revokeAndDrain();
    throw;
  }
  lease->revokeAndDrain();
  current(plan);
  require(budget->requestedBytes() > 0);
  return budget->requestedBytes();
}

// inspectReserved verifies the local SDK output and rewinds exactly once.
// The S3 provider fills its actual Velox allocation from the same open owner.
class MemberInput final : public std::streambuf {
 public:
  explicit MemberInput(Stage& stage) : stage_(stage) {}
 private:
  std::streamsize xsgetn(char* destination, std::streamsize requested) override {
    if (requested <= 0) return 0;
    const auto extent = std::min<uint64_t>(stage_.size() - offset_, requested);
    uint64_t copied = 0;
    while (copied < extent) {
      const auto bytes = std::min<uint64_t>(extent - copied, kPreparedArtifactReadWindowBytes);
      stage_.read(offset_, {reinterpret_cast<uint8_t*>(destination + copied), bytes});
      copied += bytes;
      offset_ += bytes;
    }
    return static_cast<std::streamsize>(copied);
  }
  int_type underflow() override {
    require(offset_ == stage_.size());
    return traits_type::eof();
  }
  pos_type seekoff(off_type offset, std::ios_base::seekdir dir, std::ios_base::openmode mode) override {
    if (offset != 0 || dir != std::ios_base::beg || mode != std::ios_base::in) return pos_type(-1);
    stage_.beginTransfer();
    offset_ = 0;
    return pos_type(0);
  }
  Stage& stage_;
  uint64_t offset_ = 0;
};

class LocalStage final {
 public:
  LocalStage(const Request& request, const pb::ObjectStoreExecutionBinding& local,
      const velox::VeloxMemoryGovernor& governor) : scope_(digest(local.SerializeAsString())) {
    const auto& plan = request.plan();
    require(governor.spillEnabled() && std::filesystem::path(governor.spillDirectory()).is_absolute() &&
        (governor.maxSpillBytes() <= 0 || plan.data_bytes() <= static_cast<uint64_t>(governor.maxSpillBytes())));
    const auto read = joined(request, local, [&](auto& task, const auto& input, auto slots) {
      stage_.emplace(task, input, slots, governor.spillDirectory());
    });
    prepared_.set_plan_sha256(digest(plan.SerializeAsString()));
    prepared_.set_requested_read_bytes(read);
    prepared_.set_sdk_joined(true);
    prepared_.set_candidate_version(3);
    auto* candidate = prepared_.mutable_candidate();
    *candidate->mutable_source_manifest_sha256() = source(plan).manifest_sha256();
    *candidate->mutable_intent() = plan.intent();
    const auto manifest = stage_->manifest();
    const auto transaction = stage_->transaction();
    require(manifest.size() + transaction.size() <= plan.metadata_bytes());
    candidate->set_candidate_manifest_bytes(manifest.data(), manifest.size());
    checksum(candidate->mutable_candidate_manifest_sha256(), digest(manifest));
    checksum(candidate->mutable_transaction_sha256(), digest(transaction));
    candidate->set_transaction_relative_path("_transactions/2-" + plan.intent().transaction_uuid() + ".txn");
    prepared_.set_transaction_bytes(transaction.data(), transaction.size());
    auto* data = prepared_.mutable_data();
    data->set_relative_path(std::string(stage_->relative()));
    data->set_size_bytes(stage_->size());
    data->set_sha256(stage_->digest().data(), stage_->digest().size());
    preparation_ = digest(prepared_.SerializeAsString());
  }

  std::string describeSealedInventory() const { return prepared_.SerializeAsString(); }

  void requireOwner(const pb::ObjectStoreExecutionBinding& local, const std::string& preparation) const {
    require(scope_ == digest(local.SerializeAsString()) && preparation_ == preparation);
  }

  pb::LanceReadObjectReceipt put(const Request& request, const pb::ObjectStoreExecutionBinding& local,
      velox::VeloxMemoryGovernor& governor) {
    const auto& plan = request.plan();
    const auto& input = request.put();
    const auto& data = prepared_.data();
    requireOwner(local, input.preparation_sha256());
    require(!input.reservation_id().empty() && input.data().SerializeAsString() == data.SerializeAsString());
    if (acknowledged_) {
      require(reservation_ == input.reservation_id());
      return *acknowledged_;
    }
    // Once entered, a lost response can only replay a retained ACK. No
    // inferred transfer, alternate destination or repeated provider create.
    require(reservation_.empty());
    reservation_ = input.reservation_id();
    MemberInput stream(*stage_);
    std::istream body(&stream);
    const auto& base = source(plan);
    const auto uri = base.dataset_uri() + "/" + data.relative_path();
    const auto key = uri.find('/', 5);
    require(key != std::string::npos && key > 5);
    const auto alive = [&] { current(plan); };
    std::array<char, kPreparedArtifactReadWindowBytes> scratch;
    auto draft = ArtifactObjectDraft::inspectReserved(body, uri, {data.sha256(), data.size_bytes()}, scratch, alive);
    auto storage = openScopedS3ArtifactStorage(local.SerializeAsString());
    auto pool = governor.veloxMemoryManager()->addLeafPool("original-realtime-merge-data");
    pb::LanceReadObjectReceipt receipt;
    receipt.set_relative_path(data.relative_path());
    checksum(receipt.mutable_content_sha256(), data.sha256());
    auto* revision = receipt.mutable_revision();
    revision->set_provider(pb::ExactObjectRevisionRef::PROVIDER_S3);
    revision->set_scope_sha256(base.exact_revision_scope_sha256());
    revision->set_object_key(uri.substr(key + 1));
    revision->set_size_bytes(data.size_bytes());
    auto ack = storage->putVersionedFile(body, draft, pool.get(), alive);
    revision->set_version_id(ack.version());
    acknowledged_.emplace(std::move(receipt));
    return *acknowledged_;
  }

  void retire() { stage_->close(); }

 private:
  std::optional<Stage> stage_;
  pb::LanceRealtimeMergePrepared prepared_;
  std::string scope_;
  std::string preparation_;
  std::string reservation_;
  std::optional<pb::LanceReadObjectReceipt> acknowledged_;
};

struct Errors {
  static constexpr const char* alreadyActive = "Realtime merge runtime already active";
  static constexpr const char* notAvailable = "Realtime merge slot unavailable";
  static constexpr const char* missingResult = "No original realtime merge result";
  static constexpr const char* missingInventory = "Missing sealed realtime merge inventory";
  static constexpr const char* missingOwner = "Missing original realtime merge owner";
  static constexpr const char* unconfirmed = "Realtime merge is unconfirmed";
};
OriginalOwnedStageSlot<std::string, LocalStage, Errors>& slot() {
  static OriginalOwnedStageSlot<std::string, LocalStage, Errors> value;
  return value;
}

pb::LanceRealtimeMergeResult run(const pb::RuntimeCommand& command, velox::VeloxMemoryGovernor& governor) {
  Request request;
  require(!command.has_attempt() && command.payload().value().size() <= 2 * kMiB &&
      command.payload().UnpackTo(&request) && request.SerializeAsString() == command.payload().value());
  const auto& plan = request.plan();
  current(plan);
  const auto& local = binding(command, plan);
  const auto original = digest(plan.SerializeAsString());
  pb::LanceRealtimeMergeResult result;
  result.set_request_sha256(digest(command.payload().value()));
  if (request.prepare()) {
    auto inventory = slot().observe(original);
    if (!inventory) {
      inventory = slot().prepare(original, [&] { return std::make_unique<LocalStage>(request, local, governor); });
    }
    require(result.mutable_prepared()->ParseFromString(*inventory));
  } else if (request.has_put()) {
    slot().withStage(original, [&](auto& stage) {
      *result.mutable_acknowledged() = stage.put(request, local, governor);
    });
  } else if (request.has_observe()) {
    const auto& observed = request.observe();
    require(observed.preparation_sha256().size() == 32 && !observed.observer_worker_id().empty() &&
        !observed.observer_worker().incarnation_id().empty() &&
        observed.observer_worker_id() != plan.target_worker_id());
    const auto manifest = observed.manifest().SerializeAsString();
    const auto transaction = observed.transaction().SerializeAsString();
    const auto data = observed.data().SerializeAsString();
    result.set_observed_read_bytes(joined(request, local, [&](auto& task, const auto& input, auto slots) {
      Stage::observe(task, input, slots, {manifest, transaction, data});
    }));
  } else {
    const auto& proof = request.retire_preparation_sha256();
    require(proof.size() == 32 && slot().retireWithProof(original, proof,
        [&](const auto& stage) { stage.requireOwner(local, proof); }));
    result.set_retired(true);
  }
  return result;
}
}  // namespace

void NativeRealtimeMergeControl::activate() { slot().activate(); }
void NativeRealtimeMergeControl::drain() { slot().drain(); }

pb::RuntimeCommandResponse NativeRealtimeMergeControl::execute(
    const pb::RuntimeCommand& command, velox::VeloxMemoryGovernor* governor) {
  pb::RuntimeCommandResponse response;
  try {
    require(governor && command.command_type() == pb::RUNTIME_COMMAND_TYPE_LANCE_REALTIME_MERGE);
    if (!command.has_payload() && !command.has_attempt() && command.worker_local_storage_bindings_size() == 0) {
      // Worker close only. No HTTP request without a private plan can enter JNI.
      drain();
    } else if (!command.has_attempt() && command.worker_local_storage_bindings_size() == 0 &&
               command.payload().Is<Plan>()) {
      // An internal-only timer presents the exact held plan, never an RPC
      // request. There is no provider binding, result payload or durable ACK.
      Plan plan;
      require(command.payload().value().size() <= 2 * kMiB && command.payload().UnpackTo(&plan) &&
          plan.SerializeAsString() == command.payload().value() && plan.deadline_epoch_ms() > 0 && expired(plan));
      slot().discardExpired(digest(command.payload().value()));
    } else {
      response.mutable_payload()->PackFrom(run(command, *governor));
    }
    response.set_success(true);
  } catch (const std::exception&) {
    auto* error = response.mutable_error();
    error->set_error_class(pb::ERROR_CLASS_INTERNAL);
    error->set_code("REALTIME_MERGE_UNCONFIRMED");
    error->set_message("Original realtime merge has no confirmed outcome");
    error->set_failed_component("native-realtime-merge");
    error->set_retryable(false);
  }
  return response;
}

}  // namespace pangrova::lance
