#include "engine/resource/ScopedArtifactStorage.h"
#include "engine/resource/NativeMultipartTransfer.h"
#include "engine/resource/s3/S3ScopedArtifactStorage.h"
#include "engine/resource/s3/S3ScopedMultipartTransport.h"

#ifdef PANGROVA_LINK_OSS_READER
#include "engine/resource/oss/OssScopedArtifactStorage.h"
#include "engine/resource/oss/OssProviderSession.h"
#include "engine/resource/oss/OssSdkMultipartClient.h"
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

std::unique_ptr<ScopedArtifactStorage> openScopedOriginalOssBlobStorage(const std::string& binding,
    const OriginalOssBlobRoute& original, std::string_view exactChild) {
#ifdef PANGROVA_LINK_OSS_READER
  return openScopedOriginalOssBlobArtifactStorage(binding, original, exactChild);
#else
  (void)binding; (void)original; (void)exactChild;
  throw std::invalid_argument("Private original OSS Blob storage is not linked");
#endif
}

std::unique_ptr<ScopedMultipartTransport> openScopedMultipartTransport(
    ArtifactObjectProvider provider, const std::string& binding, std::string_view uri,
    const NativeMultipartWritePolicy& policy, const std::string& workerCaBundle) {
  protocol::v2::ObjectStoreExecutionBinding parsed;
  if (binding.empty() || binding.size() > 64 * 1024 || !parsed.ParseFromString(binding)
      || policy.encryption.empty()) {
    throw std::invalid_argument("Invalid scoped Native multipart storage or original policy");
  }
  switch (provider) {
    case ArtifactObjectProvider::S3:
      return openScopedS3MultipartTransport(parsed, uri, policy, workerCaBundle);
    case ArtifactObjectProvider::OSS:
#ifdef PANGROVA_LINK_OSS_READER
      if (policy.expectedStorageOwner) {
        throw std::invalid_argument("OSS multipart policy must belong to the original OSS provider");
      }
      return openScopedOssMultipartClient(parsed, uri, workerCaBundle);
#else
      throw std::invalid_argument("Native OSS multipart transport is not linked");
#endif
  }
  throw std::invalid_argument("Provider has no original Native multipart transport");
}

}  // namespace pangrova::resource
