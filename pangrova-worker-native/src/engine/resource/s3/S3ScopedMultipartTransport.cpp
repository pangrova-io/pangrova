#include "engine/resource/s3/S3ScopedMultipartTransport.h"

#include <stdexcept>
#include <utility>

#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/WorkerStorageAuthority.h"
#include "engine/resource/s3/S3SdkMultipartClient.h"

namespace pangrova::resource {

std::unique_ptr<ScopedMultipartTransport> openScopedS3MultipartTransport(
    const protocol::v2::ObjectStoreExecutionBinding& storage, std::string_view uri,
    const NativeMultipartWritePolicy& policy, const std::string& workerCaBundle) {
  if (!storage.has_s3() || storage.has_oss() || !storage.has_catalog() || storage.tenant_id().empty()
      || !policy.expectedStorageOwner || !storage.s3().tls_enabled()) {
    throw std::invalid_argument("S3 multipart requires its existing scoped TLS deployment and explicit policy");
  }
  // Match the existing authority boundary, and parse exactly the same
  // literal bucket/key domain as retained original artifact reads.
  validateStorageLocation(storage, std::string(uri));
  const auto [bucket, key] = requireExactObjectLocation(
      protocol::v2::ExactObjectRevisionRef::PROVIDER_S3, uri, false);
  (void)requireExactObjectLocation(
      protocol::v2::ExactObjectRevisionRef::PROVIDER_S3, storage.warehouse_uri(), true);
  const auto& settings = storage.s3();
  S3SdkMultipartClient::Settings configuration{
      settings.endpoint(), settings.region(), settings.access_key(), settings.secret_key(),
      settings.security_token(), workerCaBundle, settings.path_style_access(),
      *policy.expectedStorageOwner, policy.encryption, policy.kmsKey};
  return std::make_unique<S3SdkMultipartClient>(std::move(configuration),
      std::string(bucket), std::string(key), std::string(uri));
}

}  // namespace pangrova::resource
