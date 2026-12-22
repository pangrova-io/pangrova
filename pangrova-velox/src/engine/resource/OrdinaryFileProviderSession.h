#pragma once

#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/s3/S3ExactObjectSession.h"
#ifdef PANGROVA_LINK_OSS_READER
#include "engine/resource/oss/OssProviderSession.h"
#endif

#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>

namespace pangrova::resource {

// One process-local original managed source session. This is not a new write
// grant: the original task/file custody and publication owner remain external.
class OrdinaryFileProviderSession final {
 public:
  OrdinaryFileProviderSession(const protocol::v2::ObjectStoreExecutionBinding& storage,
      const protocol::v2::CatalogExecutionBinding& catalog, const std::string& root,
      const std::string& scope, const std::string& tenant, const std::string& firstOriginalUri)
      : provider_(ordinaryFileProvider(storage)), storage_(storage), catalog_(catalog.SerializeAsString()),
        root_(root), scope_(scope), tenant_(tenant) {
    const auto key = requireKey(firstOriginalUri);
    const auto route = requireOrdinaryFileRoute({provider_, firstOriginalUri, key, scope_, catalog_, root_,
        ExactObjectRouteProfile::ManagedSource}, storage_, tenant_);
    if (provider_ == protocol::v2::ExactObjectRevisionRef::PROVIDER_S3) {
      s3_ = std::make_shared<S3ExactObjectSession>(storage, catalog, root, scope, tenant, firstOriginalUri);
      return;
    }
#ifdef PANGROVA_LINK_OSS_READER
    const auto& policy = storage.ordinary_oss_write_policy();
    const auto algorithm = policy.server_side_encryption() == protocol::v2::OrdinaryOssWritePolicy::AES256
        ? "AES256" : "KMS";
    encryption_.emplace(algorithm, policy.kms_key_id());
    oss_ = std::make_shared<OssProviderSession>(route, storage_);
#else
    (void)route;
    throw std::runtime_error("Original OSS ordinary file requires its linked official provider");
#endif
  }

  protocol::v2::ExactObjectRevisionRef::Provider provider() const noexcept { return provider_; }
  const std::string& scope() const noexcept { return scope_; }

  std::string requireKey(const std::string& uri) const {
    const auto [bucket, key] = requireExactObjectLocation(provider_, uri, false);
    (void)bucket;
    (void)requireOrdinaryFileRoute({provider_, uri, key, scope_, catalog_, root_,
        ExactObjectRouteProfile::ManagedSource}, storage_, tenant_);
    return std::string(key);
  }

  std::unique_ptr<ScopedObjectVersionReader> openVersion(const std::string& uri,
      const protocol::v2::ExactObjectRevisionRef& revision) const {
    const auto key = requireKey(uri);
    if (!validExactObjectRevisionEnvelope(revision) || revision.provider() != provider_ ||
        revision.scope_sha256() != scope_ || revision.object_key() != key) {
      throw std::invalid_argument("Original file read differs from its retained exact provider receipt");
    }
    if (s3_) return s3_->openVersion(uri, revision);
#ifdef PANGROVA_LINK_OSS_READER
    return oss_->openVersion(uri, revision.version_id(), revision.size_bytes(), *encryption_);
#else
    throw std::logic_error("Original provider is not linked");
#endif
  }

  const S3ExactObjectSession& s3() const {
    if (!s3_) throw std::logic_error("Original selected ordinary provider is not S3");
    return *s3_;
  }
#ifdef PANGROVA_LINK_OSS_READER
  const OssProviderSession& oss() const {
    if (!oss_) throw std::logic_error("Original selected ordinary provider is not OSS");
    return *oss_;
  }
  const OssEncryptionPolicy& encryption() const {
    if (!encryption_) throw std::logic_error("Original OSS encryption policy is unavailable");
    return *encryption_;
  }
#endif

 private:
  const protocol::v2::ExactObjectRevisionRef::Provider provider_;
  const protocol::v2::ObjectStoreExecutionBinding storage_;
  const std::string catalog_;
  const std::string root_;
  const std::string scope_;
  const std::string tenant_;
  std::shared_ptr<S3ExactObjectSession> s3_;
#ifdef PANGROVA_LINK_OSS_READER
  std::optional<OssEncryptionPolicy> encryption_;
  std::shared_ptr<OssProviderSession> oss_;
#endif
};

}  // namespace pangrova::resource
