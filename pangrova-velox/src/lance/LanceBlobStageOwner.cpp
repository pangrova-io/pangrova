// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#include "lance/LanceBlobStageOwner.h"
#include "pangrova/protocol/v2/runtime.pb.h"
#include "engine/resource/WorkerStorageAuthority.h"

#include <algorithm>
#include <string_view>

namespace pangrova::lance {
namespace {
bool invocationNonce(std::string_view value) {
  return value.size() == 32 && std::all_of(value.begin(), value.end(), [](char byte) {
    return (byte >= '0' && byte <= '9') || (byte >= 'a' && byte <= 'f');
  });
}
}  // namespace

LanceBlobStageOwner& LanceBlobStageOwner::instance() {
  static LanceBlobStageOwner owner;
  return owner;
}

void LanceBlobStageOwner::activate() { slot_.activate(); }
void LanceBlobStageOwner::drain() { slot_.drain(); }

std::string LanceBlobStageOwner::prepare(const LanceBlobStageInvocation& original,
    const protocol::v2::LanceBlobStageInputRequest& request,
    const protocol::v2::CatalogExecutionBinding& catalog, const std::string& tenant,
    const google::protobuf::RepeatedPtrField<protocol::v2::ObjectStoreExecutionBinding>& workerStorage,
    const LanceCBlobStageOptions& localGrant, std::shared_ptr<arrow::MemoryPool> pool,
    std::shared_ptr<resource::TaskObjectReadBudget> readBudget, std::function<bool()> stopped,
    uint64_t deadlineEpochMs, const protocol::v2::LanceBlobExtentSuccessorWitness* successor) {
  resource::FileContentDigest hash;
  hash.append(request.SerializeAsString());
  if (original.executionId.empty() || !invocationNonce(original.invocationId) ||
      original.requestSha256 != hash.finish().sha256 || original.tenant.empty() || original.tenant != tenant ||
      original.catalogIdentity != catalog.SerializeAsString() || original.datasetUri.empty() ||
      original.storageScopeSha256.size() != 32 ||
      original.closureProfile != static_cast<uint32_t>(request.closure_profile())) {
    throw std::invalid_argument("Managed Blob stage differs from its original V269 invocation");
  }
  for (const auto& winner : request.winners()) {
    resource::validateStorageLocation(original.datasetUri, winner.issued_task().storage_authority().root_uri());
  }
  if (request.has_append_base()) {
    const auto& parent = request.append_base();
    if (!parent.has_snapshot() || !parent.has_receipts() || deadlineEpochMs == 0 ||
        parent.snapshot().dataset_uri() != original.datasetUri ||
        parent.snapshot().tenant_id() != original.tenant ||
        parent.snapshot().exact_revision_scope_sha256() != original.storageScopeSha256 ||
        parent.snapshot().catalog().SerializeAsString() != original.catalogIdentity) {
      throw std::invalid_argument("Managed Blob APPEND differs from its original accepted parent");
    }
  }
  if (request.has_create_reservation()) {
    const auto& reservation = request.create_reservation();
    if (request.has_append_base() || reservation.has_base_snapshot() || reservation.tenant_id() != original.tenant ||
        reservation.exact_revision_scope_sha256() != original.storageScopeSha256) {
      throw std::invalid_argument("Extent CREATE differs from its original version-zero reservation");
    }
  }
  if (request.allocation().has_retained_file()) {
    const auto& file = request.allocation().retained_file();
    if (!original.datasetUri.starts_with("s3://") || !request.has_append_base() ||
        request.winners_size() != 1 || request.allocation().maximum_rows() != 1 ||
        request.allocation().has_retained_media() || file.execution_id() != original.executionId ||
        file.source_hold_id() != "stage-file-read:" + original.executionId || file.source_snapshot().tenant_id() != tenant) {
      throw std::invalid_argument("Retained FILE stage differs from its original single-row S3 APPEND");
    }
  }
  if (original.datasetUri.starts_with("oss://")) {
    const auto& local = resource::requireWorkerLocalStorage(workerStorage, catalog, tenant, original.datasetUri);
    if ((request.allocation().has_retained_media() && !request.has_append_base())
        || !local.has_qualified_lance_oss_blob_write()
        || local.qualified_lance_oss_blob_write().scope_sha256() != original.storageScopeSha256) {
      throw std::invalid_argument("Original OSS Blob stage differs from its original bound target scope");
    }
  }
  // This local lease is retained after the synchronous SDK prepare returns;
  // member transfer must still use the durable V269 member reservation.
  return slot_.prepare(original, [&] {
    return LanceBlobStageTransfer::fromElectedArrowInput(request, catalog, tenant, workerStorage, localGrant,
        std::move(pool), std::move(readBudget), std::move(stopped), deadlineEpochMs,
        original.datasetUri, original.requestSha256, successor);
  });
}

std::optional<std::string> LanceBlobStageOwner::observe(const LanceBlobStageInvocation& original) const {
  return slot_.observe(original);
}

void LanceBlobStageOwner::withStage(const LanceBlobStageInvocation& original,
    const std::function<void(LanceBlobStageTransfer&)>& operation) {
  if (!operation) throw std::invalid_argument("Managed Blob stage operation is absent");
  slot_.withStage(original, operation);
}

std::optional<std::string> LanceBlobStageOwner::finalizeExtent(const LanceBlobStageInvocation& original,
    const protocol::v2::LanceBlobExtentFinalizeInput& input, bool observe) {
  if (!slot_.observe(original)) return std::nullopt;
  std::optional<std::string> result;
  slot_.withStage(original,[&](auto& stage){
    result=stage.finalizeExtent(input,original.datasetUri,original.storageScopeSha256,observe);
  });
  return result;
}

bool LanceBlobStageOwner::retire(const LanceBlobStageInvocation& original) {
  if (original.closureProfile == 2 && slot_.observe(original)) {
    slot_.withStage(original,[](auto& stage){stage.requireCompleteExtent();});
  }
  return slot_.retire(original);
}

}  // namespace pangrova::lance
