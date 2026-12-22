#pragma once

#include <memory>
#include <stdexcept>
#include <string>
#include <utility>

#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/s3/S3ScopedVersionReader.h"
#include "lance_c_ffi.h"

namespace pangrova::lance {

// Only a retained Lance member needs both the SDK authority and the filesystem
// handle. The original task owns the lease for the full reader lifetime.
inline std::unique_ptr<resource::ScopedObjectVersionReader> openRetainedS3Reader(
    const LanceCStorage* authority, const protocol::v2::AcceptedSourceSnapshotRef& accepted,
    const protocol::v2::LanceReadObjectReceipt& original,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant) {
  using namespace protocol::v2;
  if (!authority || !accepted.has_catalog() || accepted.tenant_id() != tenant ||
      !original.has_revision() || original.revision().provider() != ExactObjectRevisionRef::PROVIDER_S3 ||
      accepted.exact_revision_scope_sha256() != original.revision().scope_sha256()) {
    throw std::invalid_argument("Retained managed source differs from its original S3 authority");
  }
  (void)resource::requireRetainedExactObjectRoute(original.revision(),
      accepted.dataset_uri() + "/" + original.relative_path(), accepted.catalog(), accepted.dataset_uri(),
      resource::ExactObjectRouteProfile::ManagedSource, storage, tenant);
  if (pangrova_fs_abi_version() != PANGROVA_FS_ABI_VERSION ||
      lance_ffi_abi_version() != PANGROVA_LANCE_C_FFI_ABI_VERSION) {
    throw std::runtime_error("Retained source requires the exact official SDK ABI");
  }
  const auto acceptedWire = accepted.SerializeAsString();
  const auto originalWire = original.SerializeAsString();
  resource::S3VersionReaderHandle reader(lance_ffi_managed_source_version_reader_open(authority,
      reinterpret_cast<const uint8_t*>(acceptedWire.data()), acceptedWire.size(),
      reinterpret_cast<const uint8_t*>(originalWire.data()), originalWire.size()));
  if (!reader) {
    throw std::runtime_error("Managed member differs from its original scoped Native authority");
  }
  return resource::adoptS3VersionReader(std::move(reader));
}

}  // namespace pangrova::lance
