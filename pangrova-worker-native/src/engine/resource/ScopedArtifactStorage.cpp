#include "engine/resource/ScopedArtifactStorage.h"
#include "engine/resource/s3/S3ScopedArtifactStorage.h"

#ifdef PANGROVA_LINK_OSS_READER
#include "engine/resource/oss/OssScopedArtifactStorage.h"
#endif

#include <stdexcept>

namespace pangrova::resource {

std::unique_ptr<ScopedArtifactStorage> openScopedArtifactStorage(
    ArtifactObjectProvider provider, const std::string& binding) {
  if (provider == ArtifactObjectProvider::OSS) {
#ifdef PANGROVA_LINK_OSS_READER
    return openScopedOssArtifactStorage(binding);
#else
    throw std::invalid_argument("Native OSS artifact storage is not qualified");
#endif
  }
  if (provider != ArtifactObjectProvider::S3) {
    throw std::invalid_argument("Unknown scoped artifact provider");
  }
  return openScopedS3ArtifactStorage(binding);
}

}  // namespace pangrova::resource
