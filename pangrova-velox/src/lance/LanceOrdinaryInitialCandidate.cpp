#include "engine/resource/OrdinaryInitialCandidate.h"

#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/OrdinaryFileAllocation.h"
#include "engine/resource/FileContentIdentity.h"
#include "engine/resource/storage/lease/StorageReadLease.h"
#include "engine/resource/OrdinaryFileProviderSession.h"
#include "lance/LanceOriginalReadOwners.h"
#include "lance/LanceOrdinaryAcceptedManifest.h"
#include "pangrova/protocol/v2/runtime.pb.h"
#include "lance_c_ffi.h"
#include <algorithm>
#include <array>
#include <limits>
#include <string_view>
#include <utility>
#include <unordered_map>
#include <unordered_set>

#include <stdexcept>

namespace pangrova::resource {
namespace {
namespace pb = protocol::v2;
constexpr uint64_t kMaxMetadataBytes = 8 * 1024 * 1024;
constexpr uint64_t kMaxOriginalFileBytes = 64 * 1024 * 1024;
constexpr size_t kMaxWinners = 256;
constexpr uint64_t kMaxMutationRows = 4096;

std::string digest(std::string_view bytes) {
  FileContentDigest value;
  value.append(bytes);
  return value.finish().sha256;
}
std::string hex(std::string_view raw) {
  constexpr char alphabet[] = "0123456789abcdef";
  std::string result;
  for (unsigned char byte : raw) {
    result += alphabet[byte >> 4];
    result += alphabet[byte & 15];
  }
  return result;
}
void require(bool valid) {
  if (!valid) throw std::invalid_argument("Invalid original ordinary initial publication");
}
struct CandidateBuffer {
  LanceCBuffer value{};
  ~CandidateBuffer() { if (value.data) lance_ffi_buffer_free(value); }
};
std::vector<std::string> removedDataPaths(const LanceCBuffer& buffer) {
  std::vector<std::string> paths;
  if (buffer.len == 0) return paths;
  require(buffer.data && buffer.len <= 2 * 1024 * 1024);
  std::string_view bytes(reinterpret_cast<const char*>(buffer.data), buffer.len);
  while (!bytes.empty()) {
    const auto end = bytes.find('\0');
    require(end != std::string_view::npos && paths.size() < kMaximumOrdinaryDataFiles);
    const auto path = bytes.substr(0, end);
    require(path.starts_with("data/") && path.ends_with(".lance") &&
        path.find_first_of("/\\", 5) == std::string_view::npos && (paths.empty() || paths.back() < path));
    paths.emplace_back(path);
    bytes.remove_prefix(end + 1);
  }
  return paths;
}
}  // namespace

OrdinaryInitialCandidate prepareOrdinaryInitialCandidate(const std::string& originalRequest,
    const std::string& localStorage, std::span<const OrdinaryInitialInput> inputs, uint64_t timestampMs,
    uint64_t expectedTotalRows) {
  pb::PrepareDistributedWriteRequest request;
  pb::ObjectStoreExecutionBinding storage;
  require(!originalRequest.empty() && originalRequest.size() <= 2 * 1024 * 1024 &&
      request.ParseFromString(originalRequest) && request.has_ordinary_target_worker() &&
      !request.ordinary_target_worker_id().empty() && !request.invocation_id().empty() &&
      request.has_reservation() && request.has_output_binding() && request.output_binding().has_lance() &&
      storage.ParseFromString(localStorage) &&
      inputs.size() > 0 && inputs.size() <= kMaxWinners &&
      request.fragments_size() == static_cast<int>(inputs.size()) && timestampMs != 0);
  const auto* stage = request.has_frozen_stage_projection() ? &request.frozen_stage_projection() : nullptr;
  const auto& binding = request.output_binding().lance();
  require(lance_ffi_abi_version() == PANGROVA_LANCE_C_FFI_ABI_VERSION);
  const bool update = binding.operation() == pb::LANCE_WRITE_OPERATION_UPDATE;
  const bool mutation = update || binding.operation() == pb::LANCE_WRITE_OPERATION_MERGE;
  require(!mutation || (!stage && ordinaryRowMutation(binding, ordinaryFileProviderFromRoot(binding.dataset_uri()))));
  const auto& reservation = request.reservation();
  const auto& root = binding.dataset_uri();
  const auto& scope = reservation.exact_revision_scope_sha256();
  const auto& tenant = request.security().tenant_id();
  require(binding.has_ordinary_file() && !binding.ordinary_file().has_task_attempt() &&
      binding.ordinary_file().data_uri().empty() && binding.ordinary_file().data_uris_size() == 0 &&
      ((binding.operation() == pb::LANCE_WRITE_OPERATION_CREATE && binding.expected_read_version() == 0 &&
          !binding.has_base_snapshot() && !reservation.has_base_snapshot() && !binding.ordinary_file().has_base_manifest()) ||
       ((mutation || binding.operation() == pb::LANCE_WRITE_OPERATION_APPEND ||
           ordinaryReplacement(binding, ordinaryFileProviderFromRoot(root))) && binding.expected_read_version() > 0 &&
          binding.has_base_snapshot() && reservation.has_base_snapshot() && binding.ordinary_file().has_base_manifest() &&
          binding.base_snapshot().version() == binding.expected_read_version() &&
          binding.base_snapshot().SerializeAsString() == reservation.base_snapshot().SerializeAsString() &&
          binding.ordinary_file().base_manifest().revision().scope_sha256() == scope)) &&
      binding.has_catalog() && binding.catalog().SerializeAsString() == storage.catalog().SerializeAsString() &&
      !tenant.empty() && storage.tenant_id() == tenant && reservation.tenant_id() == tenant &&
      scope.size() == 32 &&
      binding.schema_fence_sha256().algorithm() == pb::Checksum::ALGORITHM_SHA256 &&
      binding.schema_fence_sha256().digest().size() == 32 &&
      reservation.manifest_relative_path() == "_pangrova/prepared/" + request.commit_fingerprint() + ".manifest");

  std::unordered_map<std::string, const pb::DistributedWriteFragment*> elected;
  for (const auto& fragment : request.fragments()) {
    require(fragment.has_task_attempt() && fragment.sha256().algorithm() == pb::Checksum::ALGORITHM_SHA256 &&
        fragment.sha256().digest() == digest(fragment.commit_metadata()) &&
        elected.emplace(fragment.task_attempt().SerializeAsString(), &fragment).second);
  }
  const auto perWinnerCap = ordinaryMaximumFiles(binding.ordinary_file());
  std::vector<pb::LanceReadObjectReceipt> receipts;
  receipts.reserve(inputs.size() + kMaximumOrdinaryDataFiles);
  std::vector<std::vector<LanceCOrdinaryReceipt>> dataWires;
  dataWires.reserve(inputs.size());
  std::vector<LanceCOrdinaryInitialInput> wires;
  wires.reserve(inputs.size());
  std::vector<std::vector<uint64_t>> updatedIds;
  std::vector<LanceCOrdinaryMutationRows> updates;
  std::unordered_set<uint64_t> selected;
  if (mutation) {
    updatedIds.reserve(inputs.size());
    updates.reserve(inputs.size());
  }
  size_t totalFiles = 0;
  uint64_t readBytes = 0;
  uint64_t expectedRows = 0;
  std::unordered_set<std::string> locations;
  for (const auto& input : inputs) {
    const auto winner = elected.find(input.attempt);
    require(winner != elected.end());
    pb::LanceWriteFragment fragment;
    require(fragment.ParseFromString(winner->second->commit_metadata()) && fragment.has_transaction() &&
        fragment.task_attempt().SerializeAsString() == input.attempt && fragment.rows_written() == input.rows &&
        (input.rows != 0 || fragment.input_bytes() == 0) && fragment.dataset_uri() == root && fragment.write_id() == binding.write_id() &&
        fragment.operation() == binding.operation() && fragment.read_version() == binding.expected_read_version());
    if (mutation) {
      const auto& ids = fragment.updated_row_ids();
      require(input.rows <= kMaxMutationRows - expectedRows && static_cast<uint64_t>(ids.size()) <= input.rows &&
          (!update || static_cast<uint64_t>(ids.size()) == input.rows));
      for (const auto id : ids) {
        require(id <= std::numeric_limits<int64_t>::max() && selected.insert(id).second);
      }
      const auto& owned = updatedIds.emplace_back(ids.begin(), ids.end());
      updates.push_back({owned.empty() ? nullptr : owned.data(), owned.size()});
    } else {
      require(fragment.updated_row_ids_size() == 0);
    }
    elected.erase(winner);
    const bool empty = input.rows == 0;
    require(input.data.empty() == empty && input.data.size() <= perWinnerCap &&
        input.data.size() <= kMaximumOrdinaryDataFiles - totalFiles);
    totalFiles += input.data.size();
    pb::LanceReadObjectReceipt transaction;
    require(transaction.ParseFromString(input.transaction) && transaction.has_revision() &&
        transaction.has_content_sha256());
    const auto attemptSha = digest(input.attempt);
    const auto name = "attempt-" + hex(attemptSha);
    const auto& reference = fragment.transaction();
    require(transaction.relative_path() == binding.allocation_staging_prefix() + "/" + name +
            "/transaction-" + hex(reference.sha256().digest()) + ".pb" &&
        transaction.relative_path() == reference.relative_object_key() && reference.has_exact_revision() &&
        reference.s3_version_id().empty() && transaction.revision().SerializeAsString() ==
            reference.exact_revision().SerializeAsString() &&
        transaction.content_sha256().SerializeAsString() == reference.sha256().SerializeAsString() &&
        transaction.revision().size_bytes() > 0 &&
        transaction.revision().size_bytes() <= binding.ordinary_file().maximum_transaction_bytes() &&
        transaction.revision().size_bytes() <= 1024 * 1024 && locations.insert(transaction.relative_path()).second);
    uint64_t bytes = transaction.revision().size_bytes();
    std::vector<LanceCOrdinaryReceipt> dataDescriptors;
    dataDescriptors.reserve(input.data.size());
    for (size_t ordinal = 0; ordinal < input.data.size(); ++ordinal) {
      const auto& encoded = input.data[ordinal];
      pb::LanceReadObjectReceipt data;
      require(data.ParseFromString(encoded) && data.has_revision() && data.has_content_sha256() &&
          data.relative_path() == "data/" + ordinaryFileName(name, ordinal) &&
          data.content_sha256().algorithm() == pb::Checksum::ALGORITHM_SHA256 &&
          data.content_sha256().digest().size() == 32 && data.revision().size_bytes() > 0 &&
          data.revision().size_bytes() <= binding.ordinary_file().maximum_file_bytes() &&
          data.revision().size_bytes() <= kMaxOriginalFileBytes && locations.insert(data.relative_path()).second);
      require(data.revision().size_bytes() <= std::numeric_limits<uint64_t>::max() - bytes);
      bytes += data.revision().size_bytes();
      dataDescriptors.push_back({reinterpret_cast<const uint8_t*>(encoded.data()), encoded.size()});
      receipts.push_back(std::move(data));
    }
    // Independently hash every bounded file and the one original sidecar.
    // The actual original immutable extents bound all SDK metadata reopens.
    require(bytes <= (std::numeric_limits<uint64_t>::max() - readBytes) / 4 &&
        input.rows <= std::numeric_limits<uint64_t>::max() - expectedRows);
    readBytes += bytes * 4;
    expectedRows += input.rows;
    receipts.push_back(std::move(transaction));
    dataWires.push_back(std::move(dataDescriptors));
    LanceCOrdinaryInitialInput wire{};
    wire.data = empty ? nullptr : dataWires.back().data();
    wire.data_count = dataWires.back().size();
    wire.transaction = reinterpret_cast<const uint8_t*>(input.transaction.data());
    wire.transaction_len = input.transaction.size();
    std::copy_n(attemptSha.begin(), 32, wire.attempt_sha256);
    wire.rows = input.rows;
    wires.push_back(wire);
  }
  require(elected.empty());
  const auto append = binding.operation() == pb::LANCE_WRITE_OPERATION_APPEND;
  require((append || mutation) ? expectedTotalRows >= expectedRows : expectedTotalRows == expectedRows);
  if (stage) {
    require(binding.schema_profile() == pb::LANCE_DATASET_SCHEMA_PROFILE_STANDARD &&
        binding.operation() != pb::LANCE_WRITE_OPERATION_OVERWRITE && !stage->file_column().empty() &&
        stage->file_column().size() <= 256 && stage->file_column().find('\0') == std::string::npos &&
        stage->physical_projection_sha256().size() == 32 && stage->rows() == expectedRows && expectedRows > 0 &&
        expectedRows <= 4096);
  }
  if (binding.has_base_snapshot()) {
    const auto bytes = binding.ordinary_file().base_manifest().revision().size_bytes();
    require(bytes > 0 && bytes <= kMaxMetadataBytes && readBytes <= std::numeric_limits<uint64_t>::max() - bytes);
    readBytes += bytes;
  }

  const auto firstUri = root + "/" + receipts.front().relative_path();
  const auto session = std::make_shared<const OrdinaryFileProviderSession>(storage, binding.catalog(), root,
      scope, tenant, firstUri);
  const auto budget = std::make_shared<TaskObjectReadBudget>(readBytes);
  const auto lease = std::make_shared<StorageReadLease>(budget, StorageReadLease::Deadline::max(),
      1, kExactReadRangeBytes);
  std::vector<const pb::LanceReadObjectReceipt*> members;
  members.reserve(receipts.size());
  for (const auto& receipt : receipts) members.push_back(&receipt);
  CandidateBuffer transaction, manifest, removed;
  uint64_t actualRows = 0;
  std::array<uint8_t, 32> observedStageProjection{};
  try {
    lance::LanceOriginalReadOwners owners(binding.catalog(), root, scope, members, storage, tenant,
        lease, request.deadline_epoch_ms(), StorageReadLease::Deadline::max(),
        [session, root](const pb::LanceReadObjectReceipt& receipt) {
          return session->openVersion(root + "/" + receipt.relative_path(), receipt.revision());
        });
    auto slots = owners.slots();
    std::string baseManifest, baseReference;
    if (binding.has_base_snapshot()) {
      baseReference = binding.base_snapshot().SerializeAsString();
      baseManifest = lance::readOrdinaryAcceptedManifest(binding.base_snapshot(),
          binding.ordinary_file().base_manifest(), storage, tenant, budget, request.deadline_epoch_ms());
    }
    const auto scopeBytes = reinterpret_cast<const uint8_t*>(scope.data());
    const auto schemaBytes = reinterpret_cast<const uint8_t*>(binding.schema_fence_sha256().digest().data());
    const auto profile = static_cast<uint32_t>(binding.schema_profile());
    const auto operation = static_cast<uint32_t>(binding.operation());
    const auto baseRefBytes = reinterpret_cast<const uint8_t*>(baseReference.data());
    const auto baseManifestBytes = reinterpret_cast<const uint8_t*>(baseManifest.data());
    const auto prepare = [&](auto function, auto... extra) {
      return function(root.c_str(), scopeBytes, schemaBytes, request.commit_fingerprint().c_str(),
          timestampMs, request.deadline_epoch_ms(), kMaxMetadataBytes, profile, operation,
          wires.data(), wires.size(), baseRefBytes, baseReference.size(), baseManifestBytes,
          baseManifest.size(), slots.data(), slots.size(), &transaction.value, &manifest.value,
          &actualRows, extra...);
    };
    int32_t result;
    if (mutation) {
      result = prepare(lance_ffi_ordinary_mutation_prepare, updates.data(), &removed.value);
    } else if (stage) {
      result = prepare(lance_ffi_stage_ordinary_initial_prepare, stage->file_column().c_str(),
          reinterpret_cast<const uint8_t*>(stage->physical_projection_sha256().data()), stage->rows(),
          observedStageProjection.data());
    } else {
      result = prepare(lance_ffi_ordinary_initial_prepare);
    }
    if (result != 0) {
      // Never treat failure as a successful candidate or a publication witness.
      const char* message = lance_ffi_last_error();
      throw std::runtime_error(message ? message : "Original ordinary SDK preparation failed");
    }
  } catch (...) {
    lease->revokeAndDrain();
    budget->stopAndDrain();
    throw;
  }
  lease->revokeAndDrain();
  budget->stopAndDrain();
  require(actualRows == expectedTotalRows && transaction.value.data && manifest.value.data &&
      transaction.value.len > 0 && manifest.value.len > 0 && transaction.value.len <= kMaxMetadataBytes &&
      manifest.value.len <= kMaxMetadataBytes - transaction.value.len);
  return {{reinterpret_cast<const char*>(transaction.value.data), transaction.value.len},
      {reinterpret_cast<const char*>(manifest.value.data), manifest.value.len}, actualRows,
      stage ? std::string(reinterpret_cast<const char*>(observedStageProjection.data()),
          observedStageProjection.size()) : std::string{}, removedDataPaths(removed.value)};
}

}  // namespace pangrova::resource
