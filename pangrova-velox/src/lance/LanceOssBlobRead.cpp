#include "lance/LanceOssBlobRead.h"
#include "lance/LanceClosureProfile.h"

#include <stdexcept>
#include <vector>

#if defined(PANGROVA_LINK_OSS_READER)
#include <atomic>
#include <memory>
#include <openssl/crypto.h>

#include "engine/resource/BoundedCallVersionReader.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/oss/OssProviderSession.h"
#include "lance/LanceOriginalReadOwners.h"
#endif

namespace pangrova::lance {
#if defined(PANGROVA_LINK_OSS_READER)
namespace {
namespace pb = protocol::v2;
using namespace resource;
constexpr uint64_t kMaxReadBytes = 128ULL * 1024 * 1024;
constexpr uint32_t kMaxOriginalBackendCalls = 8192;
constexpr size_t kMaxResponseBytes = 16ULL * 1024 * 1024;

void require(bool present) {
  if (!present) throw std::invalid_argument("Original OSS Blob differs from its qualified read-only scope");
}

struct ResponseBuffer {
  LanceCBuffer value{};
  ~ResponseBuffer() { lance_ffi_buffer_free(value); }
};
}  // namespace
#endif

static std::string runOriginalJoinedOssRead(
    const protocol::v2::AcceptedSourceSnapshotRef& accepted,
    std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
    const protocol::v2::SecurityContext& security, uint64_t deadlineEpochMs,
    uint64_t readBytes, std::string_view canonicalRequest, std::string_view requestSha256,
    const std::string& localStorage, const OssBlobJoinedCall& call, uint64_t* requestedBytes, bool selected,
    const std::shared_ptr<resource::TaskObjectReadBudget>& originalTaskBudget = {},
    bool retainedResult = false, bool rowDelete = false, bool typed = false, bool extentProof = false) {
#if !defined(PANGROVA_LINK_OSS_READER)
  (void)accepted;
  (void)members;
  (void)security;
  (void)deadlineEpochMs;
  (void)readBytes;
  (void)canonicalRequest;
  (void)requestSha256;
  (void)localStorage;
  (void)call;
  (void)requestedBytes;
  (void)selected;
  (void)originalTaskBudget;
  (void)retainedResult;
  (void)rowDelete;
  (void)typed;
  (void)extentProof;
  throw std::invalid_argument("Original OSS Blob requires the explicitly linked V4 read owner");
#else
  pb::ObjectStoreExecutionBinding storage;
  require((typed ? accepted.closure_profile() == pb::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK
          : pangrova::lance::closure_profile::legacy(accepted))
      && (!extentProof || (typed && !selected && !retainedResult && !rowDelete && readBytes <= 8 * 1024 * 1024))
      && storage.ParseFromString(localStorage) && storage.GetReflection()->GetUnknownFields(storage).empty()
      && selected == storage.has_qualified_lance_oss_selected_read()
      && (!selected && !retainedResult) == storage.has_qualified_lance_oss_blob_read()
      && retainedResult == storage.has_qualified_lance_retained_blob_result()
      && (!retainedResult || (originalTaskBudget && !selected))
      && !storage.has_ordinary_oss_write_policy()
      && storage.has_oss() && !storage.has_s3() && accepted.has_catalog()
      && security.tenant_id() == accepted.tenant_id() && !security.principal().empty()
      && (!rowDelete || (selected && !retainedResult && !originalTaskBudget))
      && !members.empty() && members.size() <= (extentProof ? 129u : rowDelete ? 259u : 5u) && members.front()
      && readBytes > 0 && readBytes <= kMaxReadBytes && requestSha256.size() == 32
      && !canonicalRequest.empty() && canonicalRequest.size() <= kMaxResponseBytes && call);
  const auto& blob = storage.qualified_lance_oss_blob_read();
  const auto& selection = storage.qualified_lance_oss_selected_read();
  const auto& result = storage.qualified_lance_retained_blob_result();
  const auto& admitted = selected ? selection.metadata_request_sha256() : blob.request_sha256();
  const auto& scope = retainedResult ? result.exact_revision_scope_sha256()
      : (selected ? selection.scope_sha256() : blob.scope_sha256());
  require((retainedResult || (admitted.size() == 32
          && CRYPTO_memcmp(admitted.data(), requestSha256.data(), 32) == 0))
      && scope == accepted.exact_revision_scope_sha256());
  const auto root = accepted.dataset_uri();
  const auto path = root + "/" + members.front()->relative_path();
  const auto route = selected
      ? requireQualifiedOssSelectedReadRoute(members.front()->revision(), path, accepted.catalog(), root,
            storage, security.tenant_id(), requestSha256, true)
      : retainedResult
          ? requireQualifiedOssBlobResultRoute(members.front()->revision(), path, accepted.catalog(), root,
                storage, security.tenant_id())
          : requireQualifiedOssBlobReadRoute(members.front()->revision(), path, accepted.catalog(), root,
                storage, security.tenant_id());
  const auto mode = retainedResult ? result.oss_read_scope().server_side_encryption()
      : (selected ? selection.server_side_encryption() : blob.server_side_encryption());
  const auto algorithm = mode == pb::OrdinaryOssWritePolicy::AES256 ? "AES256" : "KMS";
  const OssEncryptionPolicy encryption(algorithm, retainedResult ? result.oss_read_scope().kms_key_id()
      : (selected ? selection.kms_key_id() : blob.kms_key_id()));
  const auto session = std::make_shared<const OssProviderSession>(route, storage);
  const bool ownsBudget = !originalTaskBudget;
  auto budget = originalTaskBudget;
  if (ownsBudget) {
    budget = std::make_shared<TaskObjectReadBudget>(readBytes);
  } else {
    require(!budget->stopped() && budget->tenantId() == accepted.tenant_id()
        && budget->admittedReadBytes() == readBytes);
  }
  const auto calls = std::make_shared<std::atomic_uint32_t>(kMaxOriginalBackendCalls);
  const auto lease = std::make_shared<StorageReadLease>(budget, StorageReadLease::Deadline::max(),
      1, kExactReadRangeBytes);
  ResponseBuffer buffer;
  try {
    const auto factory = [session, root, encryption, calls](const pb::LanceReadObjectReceipt& receipt) {
      const auto& revision = receipt.revision();
      auto reader = session->openVersion(root + "/" + receipt.relative_path(), revision.version_id(),
          revision.size_bytes(), encryption);
      return std::make_unique<BoundedCallVersionReader>(std::move(reader), calls);
    };
    auto owners = extentProof
        ? std::make_unique<LanceOriginalReadOwners>(LanceOriginalReadOwners::OssExtentProofTag{}, accepted,
              members, storage, security.tenant_id(), lease, deadlineEpochMs, StorageReadLease::Deadline::max(), factory)
        : selected
        ? std::make_unique<LanceOriginalReadOwners>(LanceOriginalReadOwners::OssSelectedReadTag{}, accepted,
              members, storage, security.tenant_id(), lease, deadlineEpochMs, StorageReadLease::Deadline::max(),
              factory, requestSha256, true, rowDelete)
        : retainedResult
          ? std::make_unique<LanceOriginalReadOwners>(LanceOriginalReadOwners::OssBlobResultTag{}, accepted,
                members, storage, security.tenant_id(), lease, deadlineEpochMs, StorageReadLease::Deadline::max(),
                factory)
          : std::make_unique<LanceOriginalReadOwners>(LanceOriginalReadOwners::OssBlobReadTag{}, accepted,
              members, storage, security.tenant_id(), lease, deadlineEpochMs, StorageReadLease::Deadline::max(),
              factory);
    auto slots = owners->slots();
    const auto result = call(reinterpret_cast<const uint8_t*>(canonicalRequest.data()), canonicalRequest.size(),
        slots.data(), slots.size(), &buffer.value);
    require(result == 0 && buffer.value.data && buffer.value.len > 0 && buffer.value.len <= kMaxResponseBytes);
  } catch (...) {
    lease->revokeAndDrain();
    if (ownsBudget) budget->stopAndDrain();
    throw;
  }
  lease->revokeAndDrain();
  if (ownsBudget) budget->stopAndDrain();
  require(ownsBudget || !budget->stopped());
  if (requestedBytes) *requestedBytes = budget->requestedBytes();
  return {reinterpret_cast<const char*>(buffer.value.data), buffer.value.len};
#endif
}

std::string runQualifiedOssBlobRead(
    const protocol::v2::AcceptedSourceSnapshotRef& accepted,
    std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
    const protocol::v2::SecurityContext& security, uint64_t deadlineEpochMs,
    uint64_t readBytes, std::string_view canonicalRequest, std::string_view requestSha256,
    const std::string& localStorage, const OssBlobJoinedCall& call, uint64_t* requestedBytes,
    const std::shared_ptr<resource::TaskObjectReadBudget>& originalTaskBudget) {
  return runOriginalJoinedOssRead(accepted, members, security, deadlineEpochMs, readBytes, canonicalRequest,
      requestSha256, localStorage, call, requestedBytes, false, originalTaskBudget);
}

std::string runQualifiedOssExtentBlobRead(
    const protocol::v2::AcceptedSourceSnapshotRef& accepted,
    std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
    const protocol::v2::SecurityContext& security, uint64_t deadlineEpochMs, uint64_t readBytes,
    std::string_view canonicalRequest, std::string_view requestSha256, const std::string& localStorage,
    const OssBlobJoinedCall& call, bool proof,
    const std::shared_ptr<resource::TaskObjectReadBudget>& originalTaskBudget, bool retainedResult,
    uint64_t* requestedBytes) {
  return runOriginalJoinedOssRead(accepted, members, security, deadlineEpochMs, readBytes, canonicalRequest,
      requestSha256, localStorage, call, requestedBytes, false, originalTaskBudget, retainedResult, false, true, proof);
}

std::string runQualifiedOssBlobResultRead(
    const protocol::v2::AcceptedSourceSnapshotRef& accepted,
    std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
    const protocol::v2::SecurityContext& security, uint64_t deadlineEpochMs, uint64_t readBytes,
    std::string_view canonicalRequest, std::string_view requestSha256, const std::string& localStorage,
    const OssBlobJoinedCall& call, const std::shared_ptr<resource::TaskObjectReadBudget>& originalTaskBudget) {
  return runOriginalJoinedOssRead(accepted, members, security, deadlineEpochMs, readBytes, canonicalRequest,
      requestSha256, localStorage, call, nullptr, false, originalTaskBudget, true);
}

std::string runQualifiedOssSelectedMetadata(
    const protocol::v2::AcceptedSourceSnapshotRef& accepted,
    std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
    const protocol::v2::SecurityContext& security, uint64_t deadlineEpochMs,
    uint64_t readBytes, std::string_view canonicalRequest, std::string_view requestSha256,
    const std::string& localStorage, const OssBlobJoinedCall& call, uint64_t* requestedBytes, bool typedScalar) {
  return runOriginalJoinedOssRead(accepted, members, security, deadlineEpochMs, readBytes, canonicalRequest,
      requestSha256, localStorage, call, requestedBytes, true, {}, false, false, typedScalar);
}

// A DELETE command binds every original member to its own exact canonical request.
// The observer additionally owns the two PG-reserved, verified candidate versions.
std::string runQualifiedOssRowDelete(protocol::v2::RuntimeCommandType operation,
    const protocol::v2::AcceptedSourceSnapshotRef& accepted,
    const protocol::v2::LancePartitionReadReceipts& receipts, const protocol::v2::SecurityContext& security,
    uint64_t deadlineEpochMs, uint64_t readBytes, std::string_view canonicalRequest,
    std::string_view requestSha256, const std::string& localStorage, uint64_t* requestedBytes,
    const protocol::v2::ObserveRowDeletionRequest* observer) {
  using namespace protocol::v2;
  if (!pangrova::lance::closure_profile::legacy(accepted) ||
      !pangrova::lance::closure_profile::legacy(receipts) ||
      (operation != RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS &&
       operation != RUNTIME_COMMAND_TYPE_PREPARE_ROW_DELETE &&
       operation != RUNTIME_COMMAND_TYPE_OBSERVE_ROW_DELETION) ||
      (operation == RUNTIME_COMMAND_TYPE_OBSERVE_ROW_DELETION) != (observer != nullptr) ||
      !receipts.has_manifest() || receipts.objects_size() > 256 ||
      receipts.complete_data_objects() != static_cast<uint64_t>(receipts.objects_size()) ||
      readBytes == 0 || readBytes > 8ULL * 1024 * 1024) {
    throw std::invalid_argument("Expected the original bounded OSS DELETE receipt roster");
  }
  std::vector<const LanceReadObjectReceipt*> members{&receipts.manifest()};
  for (const auto& object : receipts.objects()) members.push_back(&object);
  if (observer) {
    members.push_back(&observer->candidate_manifest());
    members.push_back(&observer->candidate_transaction());
  }
  return runOriginalJoinedOssRead(accepted, members, security, deadlineEpochMs, readBytes, canonicalRequest,
      requestSha256, localStorage,
      [operation](const uint8_t* input, size_t len, LanceCJoinedReadOwner* owners, size_t count, LanceCBuffer* output) {
        return lance_ffi_oss_row_delete_from_joined(operation, input, len, owners, count, output);
      }, requestedBytes, true, {}, false, true);
}

std::string runQualifiedOssBlobCandidate(const protocol::v2::LanceBlobCandidateObserveRequest& request,
    std::string_view canonicalRequest, const std::string& localStorage) {
#if !defined(PANGROVA_LINK_OSS_READER)
  (void)request; (void)canonicalRequest; (void)localStorage;
  throw std::invalid_argument("Original OSS Blob candidate requires the linked V4 owner");
#else
  if (!pangrova::lance::closure_profile::legacy(request) &&
      !pangrova::lance::closure_profile::extentCreateObserver(request)) {
    throw std::invalid_argument("Extent-pack candidate requires its qualified original OSS observer");
  }
  const auto& stage = request.stage();
  const auto& selection = request.selection();
  const auto& observer = request.original_observer();
  pb::ObjectStoreExecutionBinding storage;
  require(storage.ParseFromString(localStorage) && storage.GetReflection()->GetUnknownFields(storage).empty()
      && storage.has_qualified_lance_oss_blob_write() && !storage.has_ordinary_oss_write_policy()
      && !storage.has_qualified_lance_oss_blob_read() && storage.has_oss() && !storage.has_s3()
      && stage.has_catalog() && stage.has_security() && request.has_original_observer()
      && observer.request_sha256().size() == 32 && selection.has_manifest() && selection.has_transaction()
      && selection.data_and_media_size() > 0 && selection.data_and_media_size() <= 256
      && !selection.has_append_base() && !selection.has_retained_media()
      && !canonicalRequest.empty() && canonicalRequest.size() <= kMaxResponseBytes);
  const resource::OriginalOssBlobRoute original{stage.dataset_uri(), observer.request_sha256(),
      pb::QualifiedLanceOssBlobWrite::CANDIDATE_OBSERVER, std::nullopt};
  const auto& policy = storage.qualified_lance_oss_blob_write();
  require(policy.scope_sha256() == stage.exact_revision_scope_sha256());
  const auto route = resource::requireOriginalOssBlobRoute(original,
      stage.dataset_uri() + "/" + selection.manifest().relative_path(), storage, stage.security().tenant_id());
  const auto algorithm = policy.server_side_encryption() == pb::OrdinaryOssWritePolicy::AES256 ? "AES256" : "KMS";
  const resource::OssEncryptionPolicy encryption(algorithm, policy.kms_key_id());
  const auto session = std::make_shared<const resource::OssProviderSession>(route, storage);
  constexpr uint64_t originalCandidateRead = 768ULL * 1024 * 1024;
  const auto budget = std::make_shared<resource::TaskObjectReadBudget>(originalCandidateRead);
  const auto calls = std::make_shared<std::atomic_uint32_t>(kMaxOriginalBackendCalls);
  using Lease = resource::StorageReadLease;
  const auto lease = std::make_shared<Lease>(budget, Lease::Deadline::max(), 1, resource::kExactReadRangeBytes);
  std::vector<const pb::LanceReadObjectReceipt*> members{&selection.manifest(), &selection.transaction()};
  for (const auto& member : selection.data_and_media()) members.push_back(&member);
  if (selection.has_segment_manifest()) members.push_back(&selection.segment_manifest());
  if (selection.has_extent_pack()) members.push_back(&selection.extent_pack());
  const auto root = stage.dataset_uri();
  ResponseBuffer buffer;
  try {
    LanceOriginalReadOwners owners(LanceOriginalReadOwners::OssBlobCandidateTag{}, stage.catalog(), original,
        stage.exact_revision_scope_sha256(), members, storage, stage.security().tenant_id(), lease,
        stage.deadline_epoch_ms(), Lease::Deadline::max(),
        [session, root, encryption, calls](const pb::LanceReadObjectReceipt& receipt) {
          const auto& revision = receipt.revision();
          auto reader = session->openVersion(root + "/" + receipt.relative_path(), revision.version_id(),
              revision.size_bytes(), encryption);
          return std::make_unique<BoundedCallVersionReader>(std::move(reader), calls);
        }, pangrova::lance::closure_profile::extentCreateObserver(request));
    auto slots = owners.slots();
    const auto status = lance_ffi_oss_blob_observe_candidate_from_joined(
        reinterpret_cast<const uint8_t*>(canonicalRequest.data()), canonicalRequest.size(),
        slots.data(), slots.size(), &buffer.value);
    require(status == 0 && buffer.value.data && buffer.value.len > 0 && buffer.value.len <= kMaxResponseBytes);
  } catch (...) {
    lease->revokeAndDrain();
    budget->stopAndDrain();
    throw;
  }
  lease->revokeAndDrain();
  budget->stopAndDrain();
  return {reinterpret_cast<const char*>(buffer.value.data), buffer.value.len};
#endif
}

// Extend only the original bounded parent roster, preserving exact ordered
// deduplication across the selected descriptor and detached payload receipts.
#if defined(PANGROVA_LINK_OSS_READER)
static void appendTypedRetainedMediaOwners(std::vector<const pb::LanceReadObjectReceipt*>& roster,
    const pb::LanceBlobAppendBase& base, const pb::OriginalArrowRetainedMediaInput& media) {
  require(closure_profile::extentRetainedMediaParent(media, base, media.execution_id()));
  const auto add = [&](const pb::LanceReadObjectReceipt& receipt) {
    const auto found = std::find_if(roster.begin(), roster.end(), [&](const auto* original) {
      return original->relative_path() == receipt.relative_path();
    });
    if (found == roster.end()) roster.push_back(&receipt);
    else require((*found)->SerializeAsString() == receipt.SerializeAsString());
  };
  for (const auto& receipt : media.selection().descriptor_objects()) add(receipt);
  add(media.payload());
  require(roster.size() <= 642);
}
#endif

void withQualifiedOssBlobAppendParent(const protocol::v2::LanceBlobAppendBase& base,
    const protocol::v2::CatalogExecutionBinding& catalog, const std::string& tenant,
    const std::string& datasetUri, const std::string& ownerSha256, uint64_t deadlineEpochMs,
    const std::string& localStorage, const std::function<void(std::span<LanceCJoinedReadOwner>)>& call,
    const protocol::v2::LanceBlobExtentSuccessorWitness* successor,
    const protocol::v2::OriginalArrowRetainedMediaInput* retained) {
#if !defined(PANGROVA_LINK_OSS_READER)
  (void)base; (void)catalog; (void)tenant; (void)datasetUri; (void)ownerSha256;
  (void)deadlineEpochMs; (void)localStorage; (void)call; (void)successor; (void)retained;
  throw std::invalid_argument("Original OSS Blob APPEND requires the linked V4 read owner");
#else
  pb::ObjectStoreExecutionBinding storage;
  require((successor ? pangrova::lance::closure_profile::successorWitness(base, *successor)
                     : pangrova::lance::closure_profile::legacy(base)) && call && storage.ParseFromString(localStorage) && storage.GetReflection()->GetUnknownFields(storage).empty()
      && storage.has_qualified_lance_oss_blob_write() && !storage.has_ordinary_oss_write_policy()
      && !storage.has_qualified_lance_oss_blob_read() && storage.has_oss() && !storage.has_s3()
      && base.has_snapshot() && base.has_receipts() && base.receipts().has_manifest()
      && (successor || (base.receipts().objects_size() > 0 && base.receipts().objects_size() < 256
          && base.receipts().complete_data_objects() == static_cast<uint64_t>(base.receipts().objects_size())))
      && base.snapshot().catalog().SerializeAsString() == catalog.SerializeAsString()
      && base.snapshot().dataset_uri() == datasetUri && base.snapshot().tenant_id() == tenant);
  const resource::OriginalOssBlobRoute original{datasetUri, ownerSha256,
      pb::QualifiedLanceOssBlobWrite::STAGE_PRODUCER, std::nullopt};
  const auto& policy = storage.qualified_lance_oss_blob_write();
  require(policy.scope_sha256() == base.snapshot().exact_revision_scope_sha256());
  const auto route = resource::requireOriginalOssBlobRoute(original,
      datasetUri + "/" + base.receipts().manifest().relative_path(), storage, tenant);
  const auto algorithm = policy.server_side_encryption() == pb::OrdinaryOssWritePolicy::AES256 ? "AES256" : "KMS";
  const resource::OssEncryptionPolicy encryption(algorithm, policy.kms_key_id());
  const auto session = std::make_shared<const resource::OssProviderSession>(route, storage);
  const auto budget = std::make_shared<resource::TaskObjectReadBudget>(768ULL * 1024 * 1024);
  const auto calls = std::make_shared<std::atomic_uint32_t>(kMaxOriginalBackendCalls);
  using Lease = resource::StorageReadLease;
  const auto lease = std::make_shared<Lease>(budget, Lease::Deadline::max(), 1, resource::kExactReadRangeBytes);
  std::vector<const pb::LanceReadObjectReceipt*> parent{&base.receipts().manifest()};
  if (successor) {
    parent.push_back(&base.extent_pack());
    for (const auto& member : successor->tail_receipts()) parent.push_back(&member);
    for (const auto& ancestor : successor->ancestors()) parent.push_back(&ancestor.pack());
  } else {
    for (const auto& member : base.receipts().objects()) parent.push_back(&member);
    if (base.has_segment_manifest()) parent.push_back(&base.segment_manifest());
  }
  if (retained) { require(successor != nullptr); appendTypedRetainedMediaOwners(parent, base, *retained); }
  try {
    LanceOriginalReadOwners owners(LanceOriginalReadOwners::OssBlobAppendParentTag{}, base.snapshot(), original,
        parent, storage, tenant, lease, deadlineEpochMs, Lease::Deadline::max(),
        [session, datasetUri, encryption, calls](const pb::LanceReadObjectReceipt& receipt) {
          const auto& revision = receipt.revision();
          auto reader = session->openVersion(datasetUri + "/" + receipt.relative_path(), revision.version_id(),
              revision.size_bytes(), encryption);
          return std::make_unique<BoundedCallVersionReader>(std::move(reader), calls);
        }, successor != nullptr);
    call(owners.slots());
  } catch (...) {
    lease->revokeAndDrain();
    budget->stopAndDrain();
    throw;
  }
  lease->revokeAndDrain();
  budget->stopAndDrain();
#endif
}

std::string runQualifiedOssBlobAppendCandidate(const protocol::v2::LanceBlobCandidateObserveRequest& request,
    std::string_view canonicalRequest, const std::string& localStorage) {
#if !defined(PANGROVA_LINK_OSS_READER)
  (void)request; (void)canonicalRequest; (void)localStorage;
  throw std::invalid_argument("Original OSS Blob APPEND observer requires the linked V4 read owner");
#else
  if (!pangrova::lance::closure_profile::legacy(request) &&
      !pangrova::lance::closure_profile::firstExtentObserver(request) &&
      !pangrova::lance::closure_profile::extentSuccessorObserver(request)) {
    throw std::invalid_argument("Extent-pack candidate requires its qualified original OSS observer");
  }
  const auto& stage = request.stage();
  const auto& selection = request.selection();
  const auto& observer = request.original_observer();
  const auto& base = selection.append_base();
  const auto* successor = stage.has_extent_successor_witness() ? &stage.extent_successor_witness() : nullptr;
  pb::ObjectStoreExecutionBinding storage;
  require(storage.ParseFromString(localStorage) && storage.GetReflection()->GetUnknownFields(storage).empty()
      && storage.has_qualified_lance_oss_blob_write() && !storage.has_ordinary_oss_write_policy()
      && !storage.has_qualified_lance_oss_blob_read() && storage.has_oss() && !storage.has_s3()
      && stage.has_catalog() && stage.has_security() && request.has_original_observer()
      && observer.request_sha256().size() == 32 && selection.has_manifest() && selection.has_transaction()
      && selection.data_and_media_size() > 0 && selection.data_and_media_size() <= 256
      && selection.has_append_base() && base.has_snapshot()
      && base.has_receipts() && base.receipts().has_manifest() &&
      (successor || (base.receipts().objects_size() > 0 && base.receipts().objects_size() < 256
          && base.receipts().objects_size() + selection.data_and_media_size() <= 256
          && base.receipts().complete_data_objects() == static_cast<uint64_t>(base.receipts().objects_size())))
      && base.snapshot().catalog().SerializeAsString() == stage.catalog().SerializeAsString()
      && base.snapshot().dataset_uri() == stage.dataset_uri()
      && base.snapshot().tenant_id() == stage.security().tenant_id()
      && base.snapshot().exact_revision_scope_sha256() == stage.exact_revision_scope_sha256()
      && !canonicalRequest.empty() && canonicalRequest.size() <= kMaxResponseBytes);
  const auto root = stage.dataset_uri();
  const resource::OriginalOssBlobRoute original{root, observer.request_sha256(),
      pb::QualifiedLanceOssBlobWrite::CANDIDATE_OBSERVER, std::nullopt};
  const auto& policy = storage.qualified_lance_oss_blob_write();
  require(policy.scope_sha256() == stage.exact_revision_scope_sha256());
  const auto route = resource::requireOriginalOssBlobRoute(original,
      root + "/" + selection.manifest().relative_path(), storage, stage.security().tenant_id());
  const auto algorithm = policy.server_side_encryption() == pb::OrdinaryOssWritePolicy::AES256 ? "AES256" : "KMS";
  const resource::OssEncryptionPolicy encryption(algorithm, policy.kms_key_id());
  const auto session = std::make_shared<const resource::OssProviderSession>(route, storage);
  const auto budget = std::make_shared<resource::TaskObjectReadBudget>(768ULL * 1024 * 1024);
  const auto calls = std::make_shared<std::atomic_uint32_t>(kMaxOriginalBackendCalls);
  using Lease = resource::StorageReadLease;
  const auto lease = std::make_shared<Lease>(budget, Lease::Deadline::max(), 1, resource::kExactReadRangeBytes);
  std::vector<const pb::LanceReadObjectReceipt*> parent{&base.receipts().manifest()};
  if (successor) {
    parent.push_back(&base.extent_pack());
    for (const auto& member : successor->tail_receipts()) parent.push_back(&member);
    for (const auto& ancestor : successor->ancestors()) parent.push_back(&ancestor.pack());
  } else {
    for (const auto& member : base.receipts().objects()) parent.push_back(&member);
    if (base.has_segment_manifest()) parent.push_back(&base.segment_manifest());
  }
  if (successor && selection.has_retained_media()) appendTypedRetainedMediaOwners(parent, base, selection.retained_media());
  std::vector<const pb::LanceReadObjectReceipt*> candidate{&selection.manifest(), &selection.transaction()};
  for (const auto& member : selection.data_and_media()) candidate.push_back(&member);
  if (selection.has_segment_manifest()) candidate.push_back(&selection.segment_manifest());
  if (selection.has_extent_pack()) candidate.push_back(&selection.extent_pack());
  const auto factory = [session, root, encryption, calls](const pb::LanceReadObjectReceipt& receipt) {
    const auto& revision = receipt.revision();
    auto reader = session->openVersion(root + "/" + receipt.relative_path(), revision.version_id(),
        revision.size_bytes(), encryption);
    return std::make_unique<BoundedCallVersionReader>(std::move(reader), calls);
  };
  ResponseBuffer buffer;
  try {
    LanceOriginalReadOwners parentOwners(LanceOriginalReadOwners::OssBlobAppendParentTag{}, base.snapshot(), original,
        parent, storage, stage.security().tenant_id(), lease, stage.deadline_epoch_ms(), Lease::Deadline::max(), factory,
        successor != nullptr);
    LanceOriginalReadOwners candidateOwners(LanceOriginalReadOwners::OssBlobCandidateTag{}, stage.catalog(), original,
        stage.exact_revision_scope_sha256(), candidate, storage, stage.security().tenant_id(), lease,
        stage.deadline_epoch_ms(), Lease::Deadline::max(), factory,
        pangrova::lance::closure_profile::firstExtentObserver(request) || successor != nullptr);
    auto parentSlots = parentOwners.slots();
    auto candidateSlots = candidateOwners.slots();
    const auto observe = selection.has_retained_media()
        ? lance_ffi_oss_blob_observe_retained_append_from_joined : lance_ffi_oss_blob_observe_append_from_joined;
    const auto status = observe(
        reinterpret_cast<const uint8_t*>(canonicalRequest.data()), canonicalRequest.size(),
        parentSlots.data(), parentSlots.size(), candidateSlots.data(), candidateSlots.size(), &buffer.value);
    require(status == 0 && buffer.value.data && buffer.value.len > 0 && buffer.value.len <= kMaxResponseBytes);
  } catch (...) {
    lease->revokeAndDrain();
    budget->stopAndDrain();
    throw;
  }
  lease->revokeAndDrain();
  budget->stopAndDrain();
  return {reinterpret_cast<const char*>(buffer.value.data), buffer.value.len};
#endif
}

}  // namespace pangrova::lance
