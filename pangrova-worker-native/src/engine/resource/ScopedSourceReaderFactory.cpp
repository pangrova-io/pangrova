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

}  // namespace pangrova::resource
