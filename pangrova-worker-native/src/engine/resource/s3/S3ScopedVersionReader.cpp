#include "engine/resource/s3/S3ScopedVersionReader.h"
#include "engine/resource/ExactObjectRoute.h"
#include "engine/split/ExactSourceIdentity.h"

#include <algorithm>
#include <stdexcept>
#include <utility>

#include "lance/LanceStorageContext.h"
#include "pangrova_fs_ffi.h"

namespace pangrova::resource {
namespace {
using SourceReaderHandle = std::unique_ptr<PangrovaFsVersionReader, decltype(&pangrova_fs_version_reader_close)>;

class S3ScopedObjectVersionReader final : public ScopedObjectVersionReader {
 public:
  explicit S3ScopedObjectVersionReader(SourceReaderHandle reader) : reader_(std::move(reader)) {}
  void readRange(uint64_t offset, uint64_t count, char* destination,
      const ScopedRangeReadContext& context) const override {
    if (context.stopped && context.stopped()) throw ScopedRangeReadError(RangeStatus::REVOKED);
    if (ScopedRangeReadContext::Clock::now() >= context.deadline) {
      throw ScopedRangeReadError(RangeStatus::DEADLINE);
    }
    if (!destination || count == 0 || count > 8ULL * 1024 * 1024) {
      throw ScopedRangeReadError(RangeStatus::INVALID_RANGE);
    }
    if (context.beforeCall) context.beforeCall();
    const auto status = pangrova_fs_version_reader_read(reader_.get(), offset,
        reinterpret_cast<uint8_t*>(destination), static_cast<size_t>(count), remainingMillis(context));
    if (status == PANGROVA_FS_DEADLINE) throw ScopedRangeReadError(RangeStatus::DEADLINE);
    if (status != PANGROVA_FS_OK) throw ScopedRangeReadError(RangeStatus::TRANSPORT);
  }

  ObservedObjectStat statExact(const ScopedRangeReadContext& context) const override {
    if (!context.stopped || !context.beforeCall || context.deadline == ScopedRangeReadContext::Clock::time_point::max()) {
      throw ScopedRangeReadError(RangeStatus::UNSUPPORTED);
    }
    if (context.stopped()) throw ScopedRangeReadError(RangeStatus::REVOKED);
    if (ScopedRangeReadContext::Clock::now() >= context.deadline) throw ScopedRangeReadError(RangeStatus::DEADLINE);
    context.beforeCall();
    PangrovaFsObjectStat observed{};
    const auto status = pangrova_fs_version_reader_stat(reader_.get(), remainingMillis(context), &observed);
    switch (status) {
      case PANGROVA_FS_OK: break;
      case PANGROVA_FS_DEADLINE: throw ScopedRangeReadError(RangeStatus::DEADLINE);
      case PANGROVA_FS_AUTHORIZATION: throw ScopedRangeReadError(RangeStatus::AUTHORIZATION);
      case PANGROVA_FS_RESPONSE: throw ScopedRangeReadError(RangeStatus::RESPONSE);
      default: throw ScopedRangeReadError(RangeStatus::TRANSPORT);
    }
    if (observed.version_len == 0 || observed.version_len > PANGROVA_FS_STAT_MAX_VERSION_BYTES ||
        observed.etag_len > PANGROVA_FS_STAT_MAX_ETAG_BYTES) {
      throw ScopedRangeReadError(RangeStatus::RESPONSE);
    }
    std::optional<std::string> etag;
    if (observed.etag_len) {
      etag.emplace(reinterpret_cast<const char*>(observed.etag), observed.etag_len);
    }
    return ObservedObjectStat(std::string(reinterpret_cast<const char*>(observed.version), observed.version_len),
        observed.size, std::chrono::sys_seconds{std::chrono::seconds{observed.last_modified_seconds}}, std::move(etag));
  }

 private:
  static uint64_t remainingMillis(const ScopedRangeReadContext& context) {
    const auto now = ScopedRangeReadContext::Clock::now();
    if (context.deadline <= now) throw ScopedRangeReadError(RangeStatus::DEADLINE);
    const auto until = std::min(context.deadline, now + std::chrono::seconds(30));
    const auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(until - now).count();
    if (millis <= 0) throw ScopedRangeReadError(RangeStatus::DEADLINE);
    return static_cast<uint64_t>(millis);
  }

  const SourceReaderHandle reader_;
};
}  // namespace

std::unique_ptr<ScopedObjectVersionReader> openScopedS3SourceReader(
    const protocol::v2::DataSplit& selected,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant) {
  const auto source = split::requireExactSourceIdentity(selected);
  (void)split::requireExactSourceStorageRoute(source, storage, tenant);
  if (source.provider != protocol::v2::ExactObjectRevisionRef::PROVIDER_S3) {
    throw std::invalid_argument("Invalid exact scoped source authority");
  }
  // The original Rust scoped S3 reader owns its storage state; only the S3
  // branch constructs this existing FFI storage authority.
  const auto binding = storage.SerializeAsString();
  if (binding.empty() || pangrova_fs_abi_version() != PANGROVA_FS_ABI_VERSION ||
      lance_ffi_abi_version() != PANGROVA_LANCE_C_FFI_ABI_VERSION) {
    throw std::runtime_error("Scoped source backend requires exact Native ABI and storage authority");
  }
  lance::LanceStorageContext authority(binding);
  const auto* scope = reinterpret_cast<const uint8_t*>(source.scope_sha256.data());
  const auto* catalog = reinterpret_cast<const uint8_t*>(source.catalog.data());
  const auto openPublished = source.paimon ? lance_ffi_paimon_source_version_reader_open
                                          : lance_ffi_iceberg_source_version_reader_open;
  auto* handle = source.table_root.empty()
      ? lance_ffi_source_version_reader_open(authority.get(), source.uri.c_str(),
          source.provider_version.c_str(), source.size, scope, catalog, source.catalog.size(), tenant.c_str())
      : openPublished(authority.get(), source.uri.c_str(),
          source.provider_version.c_str(), source.size, scope, catalog, source.catalog.size(), tenant.c_str(),
          source.table_root.c_str());
  SourceReaderHandle reader(handle, pangrova_fs_version_reader_close);
  if (!reader) {
    throw std::runtime_error("Exact source revision differs from the scoped Native authority");
  }
  return std::make_unique<S3ScopedObjectVersionReader>(std::move(reader));
}

std::unique_ptr<ScopedObjectVersionReader> openScopedS3RetainedReader(
    const LanceCStorage* authority, const protocol::v2::AcceptedSourceSnapshotRef& accepted,
    const protocol::v2::LanceReadObjectReceipt& original,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant) {
  using namespace protocol::v2;
  if (!authority || !accepted.has_catalog() || accepted.tenant_id() != tenant ||
      !original.has_revision() || original.revision().provider() != ExactObjectRevisionRef::PROVIDER_S3 ||
      accepted.exact_revision_scope_sha256() != original.revision().scope_sha256()) {
    throw std::invalid_argument("Retained managed source differs from its original S3 authority");
  }
  (void)requireRetainedExactObjectRoute(original.revision(),
      accepted.dataset_uri() + "/" + original.relative_path(), accepted.catalog(), accepted.dataset_uri(),
      ExactObjectRouteProfile::ManagedSource, storage, tenant);
  if (pangrova_fs_abi_version() != PANGROVA_FS_ABI_VERSION ||
      lance_ffi_abi_version() != PANGROVA_LANCE_C_FFI_ABI_VERSION) {
    throw std::runtime_error("Retained source requires the exact official SDK ABI");
  }
  const auto acceptedWire = accepted.SerializeAsString();
  const auto originalWire = original.SerializeAsString();
  SourceReaderHandle reader(lance_ffi_managed_source_version_reader_open(authority,
      reinterpret_cast<const uint8_t*>(acceptedWire.data()), acceptedWire.size(),
      reinterpret_cast<const uint8_t*>(originalWire.data()), originalWire.size()),
      pangrova_fs_version_reader_close);
  if (!reader) {
    throw std::runtime_error("Managed member differs from its original scoped Native authority");
  }
  return std::make_unique<S3ScopedObjectVersionReader>(std::move(reader));
}

std::unique_ptr<ScopedObjectVersionReader> openScopedS3ArtifactReader(
    const PangrovaFsS3Storage* storage, const ArtifactObjectRevision& original) {
  SourceReaderHandle reader(pangrova_fs_artifact_version_reader_open(storage,
      original.uri().c_str(), original.version().c_str(), original.size()), pangrova_fs_version_reader_close);
  if (!reader) throw std::runtime_error("Exact artifact differs from its scoped Native authority");
  return std::make_unique<S3ScopedObjectVersionReader>(std::move(reader));
}

}  // namespace pangrova::resource
