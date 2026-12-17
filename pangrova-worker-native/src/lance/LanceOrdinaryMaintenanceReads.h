#pragma once

#include "engine/resource/OrdinaryFileProviderSession.h"
#include "engine/resource/s3/S3ScopedVersionReader.h"
#include "lance/LanceOriginalReadOwners.h"
#include "lance/LanceStorageContext.h"

#include <memory>
#include <stdexcept>
#include <string>

namespace pangrova::lance {

// Keeps the original S3 retained-read path unchanged. OSS requires the exact
// ordinary versioned provider scope and passes its independent Native ABI.
inline LanceCOrdinaryRewriteTask* openOrdinaryMaintenanceReads(
    const protocol::v2::AcceptedSourceSnapshotRef& source,
    const protocol::v2::ObjectStoreExecutionBinding& storage,
    std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
    const std::shared_ptr<resource::StorageReadLease>& lease,
    const LanceCRewriteBytes& accepted, std::span<const LanceCRewriteBytes> receipts,
    const uint8_t* completeDigest, const LanceCOrdinaryRewriteProfile& profile,
    uint64_t deadline, uint64_t rowBound, uint64_t metadataBytes, uint64_t decodedBytes,
    const LanceCRecordedBTreeSource* btree = nullptr) {
  namespace pb = protocol::v2;
  const auto provider = resource::ordinaryFileProvider(storage);
  if (provider != resource::ordinaryFileProviderFromRoot(source.dataset_uri()) || members.empty()
      || members.size() != receipts.size() || !members.front()) {
    throw std::invalid_argument("Original Lance maintenance provider differs from its accepted source");
  }
  using Lease = resource::StorageReadLease;
  if (provider == pb::ExactObjectRevisionRef::PROVIDER_S3) {
    auto authority = std::make_shared<const LanceStorageContext>(storage.SerializeAsString());
    LanceOriginalReadOwners readers(source, members, storage, source.tenant_id(), lease, deadline,
        Lease::Deadline::max(), [authority, storage, source](const auto& receipt) {
          return resource::openScopedS3RetainedReader(authority->get(), source, receipt, storage, storage.tenant_id());
        });
    auto slots = readers.slots();
    if (btree) {
      return lance_ffi_recorded_btree_plan_open(&accepted, receipts.data(), receipts.size(), completeDigest,
          slots.data(), &profile, deadline, rowBound, metadataBytes, decodedBytes, btree);
    }
    return lance_ffi_ordinary_rewrite_open(&accepted, receipts.data(), receipts.size(), completeDigest,
        slots.data(), &profile, deadline, rowBound, metadataBytes, decodedBytes);
  }

  if (btree) {
    throw std::invalid_argument("Recorded BTree planning requires its original S3 cohort");
  }
  const auto& root = source.dataset_uri();
  const auto& manifest = *members.front();
  if (!source.has_catalog() || source.naming_scheme() != "V2"
      || source.accepted_origin_catalog_revision() != source.catalog().catalog_revision()
      || !manifest.has_revision() || manifest.relative_path() != source.manifest_relative_path()
      || manifest.revision().size_bytes() != source.size_bytes()) {
    throw std::invalid_argument("Original OSS maintenance requires its exact V2 accepted manifest");
  }
  auto session = std::make_shared<const resource::OrdinaryFileProviderSession>(storage, source.catalog(),
      root, source.exact_revision_scope_sha256(), source.tenant_id(), root + "/" + manifest.relative_path());
  LanceOriginalReadOwners readers(source.catalog(), root, source.exact_revision_scope_sha256(),
      members, storage, source.tenant_id(), lease, deadline, Lease::Deadline::max(),
      [session, root](const auto& receipt) {
        return session->openVersion(root + "/" + receipt.relative_path(), receipt.revision());
      });
  auto slots = readers.slots();
  return lance_ffi_ordinary_oss_rewrite_open(&accepted, receipts.data(), receipts.size(), completeDigest,
      slots.data(), &profile, deadline, rowBound, metadataBytes, decodedBytes);
}

}  // namespace pangrova::lance
