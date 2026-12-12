#include "engine/resource/ScopedSourceReaderFactory.h"

#ifdef PANGROVA_LINK_OSS_READER
#include "engine/resource/oss/OssScopedVersionReader.h"
#endif
#include "engine/resource/s3/S3ScopedVersionReader.h"
#include "engine/split/ExactSourceIdentity.h"

#include <stdexcept>

namespace pangrova::resource {

std::unique_ptr<ScopedObjectVersionReader> openScopedSourceReader(
    const protocol::v2::DataSplit& selected, const protocol::v2::ObjectStoreExecutionBinding& storage,
    const std::string& tenant, const ScopedSourceReaderFactory& ossProvider) {
  const auto source = split::requireExactSourceIdentity(selected);
  (void)split::requireExactSourceStorageRoute(source, storage, tenant);
  if (source.provider == protocol::v2::ExactObjectRevisionRef::PROVIDER_OSS) {
    if (!ossProvider) {
#ifdef PANGROVA_LINK_OSS_READER
      return openPrivateOssSourceReader(selected, storage, tenant);
#else
      throw std::invalid_argument("Native OSS exact source provider is unavailable");
#endif
    }
    auto reader = ossProvider(selected, storage, tenant);
    if (!reader) throw std::invalid_argument("Native OSS exact source provider returned no reader");
    return reader;
  }
  if (source.provider != protocol::v2::ExactObjectRevisionRef::PROVIDER_S3) {
    throw std::invalid_argument("Invalid exact scoped source authority");
  }
  return openScopedS3SourceReader(selected, storage, tenant);
}

std::unique_ptr<ScopedObjectVersionReader> openScopedPaimonMorSourceReader(
    const split::ExactPaimonMorReadContext& group, size_t ordinal) {
  const auto& source = group.member(ordinal);
  const auto& storage = group.storage();
  const auto& tenant = storage.tenant_id();
  (void)split::requireExactSourceStorageRoute(source, storage, tenant);
  if (source.provider == protocol::v2::ExactObjectRevisionRef::PROVIDER_S3) {
    return openScopedS3SourceReader(source, storage, tenant);
  }
#ifdef PANGROVA_LINK_OSS_READER
  if (source.provider == protocol::v2::ExactObjectRevisionRef::PROVIDER_OSS) {
    return openPrivateOssSourceReader(source, storage, tenant);
  }
#endif
  throw std::invalid_argument("Native retained Paimon member provider is unavailable");
}

std::unique_ptr<ScopedObjectVersionReader> openScopedPaimonDeletionVectorReader(
    const split::ExactSourceReadContext& context) {
  if (!context.storage) throw std::invalid_argument("Exact Paimon vector requires its original storage owner");
  const auto source = split::requirePaimonExactDeletionVectorIdentity(context.split);
  const auto& storage = *context.storage;
  const auto& tenant = storage.tenant_id();
  (void)split::requireExactSourceStorageRoute(source, storage, tenant);
  if (source.provider == protocol::v2::ExactObjectRevisionRef::PROVIDER_S3) {
    return openScopedS3SourceReader(source, storage, tenant);
  }
#ifdef PANGROVA_LINK_OSS_READER
  if (source.provider == protocol::v2::ExactObjectRevisionRef::PROVIDER_OSS &&
      storage.has_qualified_paimon_oss_logical_read() &&
      storage.qualified_paimon_oss_logical_read().scope_sha256() == source.scope_sha256) {
    return openPrivateOssSourceReader(source, storage, tenant);
  }
#endif
  throw std::invalid_argument("Retained Paimon MOW vector provider is not qualified");
}

}  // namespace pangrova::resource
