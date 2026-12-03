#include "engine/resource/ScopedArtifactStorage.h"
#include "engine/resource/s3/S3ScopedArtifactStorage.h"

#include <stdexcept>

namespace pangrova::resource {

std::unique_ptr<ScopedArtifactStorage> openScopedArtifactStorage(
    ArtifactObjectProvider provider, const std::string& binding) {
  if (provider != ArtifactObjectProvider::S3) {
    throw std::invalid_argument("Native OSS artifact storage is not qualified");
  }
  return openScopedS3ArtifactStorage(binding);
}

}  // namespace pangrova::resource
