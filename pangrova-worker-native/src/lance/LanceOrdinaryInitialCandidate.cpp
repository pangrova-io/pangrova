#include "engine/resource/OrdinaryInitialCandidate.h"

#ifdef PANGROVA_LINK_OSS_READER
#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/OrdinaryFileAllocation.h"
#include "engine/resource/FileContentIdentity.h"
#include "engine/resource/StorageReadLease.h"
#include "engine/resource/oss/OssProviderSession.h"
#include "lance/LanceOriginalReadOwners.h"
#include "lance/LanceOrdinaryAcceptedManifest.h"
#include "pangrova/protocol/v2/runtime.pb.h"
#include "lance_c_ffi.h"
#include <algorithm>
#include <limits>
#include <unordered_map>
#include <unordered_set>
#endif

#include <stdexcept>

namespace pangrova::resource {
#ifdef PANGROVA_LINK_OSS_READER
namespace {
namespace pb = protocol::v2;
constexpr uint64_t kMaxMetadataBytes = 8 * 1024 * 1024;
constexpr uint64_t kMaxOriginalFileBytes = 64 * 1024 * 1024;
constexpr size_t kMaxWinners = 256;
constexpr auto provider = pb::ExactObjectRevisionRef::PROVIDER_OSS;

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
}  // namespace
#endif

OrdinaryInitialCandidate prepareOrdinaryInitialCandidate(const std::string& originalRequest,
    const std::string& localStorage, std::span<const OrdinaryInitialInput> inputs, uint64_t timestampMs, uint64_t expectedTotalRows) {
#ifndef PANGROVA_LINK_OSS_READER
  throw std::logic_error("Original ordinary publication requires the linked OSS provider owner");
#else
  pb::PrepareDistributedWriteRequest request;
  pb::ObjectStoreExecutionBinding storage;
  require(!originalRequest.empty() && originalRequest.size() <= 2 * 1024 * 1024 &&
      request.ParseFromString(originalRequest) && request.has_ordinary_target_worker() &&
      !request.ordinary_target_worker_id().empty() && !request.invocation_id().empty() &&
      request.has_reservation() && request.has_output_binding() && request.output_binding().has_lance() &&
      storage.ParseFromString(localStorage) && storage.has_ordinary_oss_write_policy() &&
      inputs.size() > 0 && inputs.size() <= kMaxWinners &&
      request.fragments_size() == static_cast<int>(inputs.size()) && timestampMs != 0);
  const auto& binding = request.output_binding().lance();
  const auto& policy = storage.ordinary_oss_write_policy();
  const auto& reservation = request.reservation();
  const auto& root = binding.dataset_uri();
  const auto& scope = reservation.exact_revision_scope_sha256();
  const auto& tenant = request.security().tenant_id();
  require(binding.has_ordinary_file() && !binding.ordinary_file().has_task_attempt() &&
      binding.ordinary_file().data_uri().empty() && binding.ordinary_file().data_uris_size() == 0 &&
      ((binding.operation() == pb::LANCE_WRITE_OPERATION_CREATE && binding.expected_read_version() == 0 &&
          !binding.has_base_snapshot() && !reservation.has_base_snapshot() && !binding.ordinary_file().has_base_manifest()) ||
       (binding.operation() == pb::LANCE_WRITE_OPERATION_APPEND && binding.expected_read_version() > 0 &&
          binding.has_base_snapshot() && reservation.has_base_snapshot() && binding.ordinary_file().has_base_manifest() &&
          binding.base_snapshot().version() == binding.expected_read_version() &&
          binding.base_snapshot().SerializeAsString() == reservation.base_snapshot().SerializeAsString() &&
          binding.ordinary_file().base_manifest().revision().scope_sha256() == scope)) &&
      binding.has_catalog() && binding.catalog().SerializeAsString() == storage.catalog().SerializeAsString() &&
      !tenant.empty() && storage.tenant_id() == tenant && reservation.tenant_id() == tenant &&
      scope.size() == 32 && scope == policy.scope_sha256() &&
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
  require(append ? expectedTotalRows >= expectedRows : expectedTotalRows == expectedRows);
  if (append) {
    const auto bytes = binding.ordinary_file().base_manifest().revision().size_bytes();
    require(bytes > 0 && bytes <= kMaxMetadataBytes && readBytes <= std::numeric_limits<uint64_t>::max() - bytes);
    readBytes += bytes;
  }

  const auto firstUri = root + "/" + receipts.front().relative_path();
  const auto originalCatalog = binding.catalog().SerializeAsString();
  const auto route = requireOrdinaryOssWriteRoute({provider, firstUri, receipts.front().revision().object_key(),
      scope, originalCatalog, root, ExactObjectRouteProfile::ManagedSource}, storage, tenant);
  const auto algorithm = policy.server_side_encryption() == pb::OrdinaryOssWritePolicy::AES256 ? "AES256" : "KMS";
  const OssEncryptionPolicy encryption(algorithm, policy.kms_key_id());
  const auto session = std::make_shared<const OssProviderSession>(route, storage);
  const auto budget = std::make_shared<TaskObjectReadBudget>(readBytes);
  const auto lease = std::make_shared<StorageReadLease>(budget, StorageReadLease::Deadline::max(),
      1, kExactReadRangeBytes);
  std::vector<const pb::LanceReadObjectReceipt*> members;
  members.reserve(receipts.size());
  for (const auto& receipt : receipts) members.push_back(&receipt);
  CandidateBuffer transaction, manifest;
  uint64_t actualRows = 0;
  try {
    lance::LanceOriginalReadOwners owners(binding.catalog(), root, scope, members, storage, tenant,
        lease, request.deadline_epoch_ms(), StorageReadLease::Deadline::max(),
        [session, root, encryption](const pb::LanceReadObjectReceipt& receipt) {
          const auto& revision = receipt.revision();
          return session->openVersion(root + "/" + receipt.relative_path(), revision.version_id(),
              revision.size_bytes(), encryption);
        });
    auto slots = owners.slots();
    std::string baseManifest, baseReference;
    if (append) {
      baseReference = binding.base_snapshot().SerializeAsString();
      baseManifest = lance::readOrdinaryAcceptedManifest(binding.base_snapshot(),
          binding.ordinary_file().base_manifest(), storage, tenant, budget, request.deadline_epoch_ms());
    }
    const auto result = lance_ffi_ordinary_initial_prepare(root.c_str(),
        reinterpret_cast<const uint8_t*>(scope.data()),
        reinterpret_cast<const uint8_t*>(binding.schema_fence_sha256().digest().data()),
        request.commit_fingerprint().c_str(), timestampMs, request.deadline_epoch_ms(), kMaxMetadataBytes,
        wires.data(), wires.size(), reinterpret_cast<const uint8_t*>(baseReference.data()), baseReference.size(),
        reinterpret_cast<const uint8_t*>(baseManifest.data()), baseManifest.size(), slots.data(), slots.size(),
        &transaction.value, &manifest.value, &actualRows);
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
      {reinterpret_cast<const char*>(manifest.value.data), manifest.value.len}, actualRows};
#endif
}

}  // namespace pangrova::resource
