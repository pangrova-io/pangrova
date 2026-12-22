#pragma once

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/ScopedObjectVersionReader.h"

namespace AlibabaCloud::OSS { class GeneratePresignedUrlRequest; }

namespace pangrova::resource {
class OssSdkSigner;
class OssSdkMultipartClient;
class OssScopedVersionReader;
class OssVersionedPutBody;

// The already-issued owner's explicit storage write policy. Configuration,
// original issuance, durable ACK custody and publication remain upstream.
class OssEncryptionPolicy final {
 public:
  OssEncryptionPolicy(std::string algorithm, std::string kmsKeyId = {});
  const std::string& algorithm() const noexcept { return algorithm_; }
  const std::string& kmsKeyId() const noexcept { return kmsKeyId_; }
 private:
  const std::string algorithm_;
  const std::string kmsKeyId_;
};

// One immutable, explicitly configured OSS provider session. Existing task
// and publication proofs remain with the caller. All source and artifact
// operations use the same SDK signer and bounded, joined provider transport.
class OssProviderSession final : public std::enable_shared_from_this<OssProviderSession> {
 public:
  OssProviderSession(ExactObjectRoute route, const protocol::v2::ObjectStoreExecutionBinding& storage,
      std::string workerCaBundle = {});
  ~OssProviderSession();
  OssProviderSession(const OssProviderSession&) = delete;
  OssProviderSession& operator=(const OssProviderSession&) = delete;

  // Artifact caller has already retained the exact draft/receipt. The
  // session independently validates its canonical warehouse membership.
  std::unique_ptr<ScopedObjectVersionReader> openVersion(
      std::string_view uri, std::string version, uint64_t size) const;
  std::string putVersioned(std::string_view uri, OssVersionedPutBody& body) const;

  // Same bounded PUT and original version ACK, with an explicitly admitted
  // write encryption policy. Persist the original ACK before independent
  // statExact and complete readback. An ACK alone is not encryption proof.
  std::string putVersioned(std::string_view uri, OssVersionedPutBody& body,
      const OssEncryptionPolicy& encryption) const;
  // The ordinary exact reader additionally verifies the original write
  // policy on its independent statExact observation, not on a latest HEAD.
  std::unique_ptr<ScopedObjectVersionReader> openVersion(
      std::string_view uri, std::string version, uint64_t size, const OssEncryptionPolicy& encryption) const;

  const std::string& bucket() const noexcept { return route_.bucket; }
  const std::string& workerCaBundle() const noexcept { return workerCaBundle_; }
 private:
  friend class OssScopedVersionReader;
  friend std::unique_ptr<OssSdkMultipartClient> openScopedOssMultipartClient(
      const protocol::v2::ObjectStoreExecutionBinding&, std::string_view, const std::string&);
  std::string sign(const AlibabaCloud::OSS::GeneratePresignedUrlRequest& request) const;
  std::string requireObjectKey(std::string_view uri) const;
  std::string putVersionedImpl(std::string_view uri, OssVersionedPutBody& body,
      const OssEncryptionPolicy* encryption) const;
  const ExactObjectRoute route_;
  const std::string warehouse_;
  const std::string workerCaBundle_;
  // Keep SDK initialized while the shared reader/signer lives.
  const std::unique_ptr<OssSdkSigner> signer_;
  const std::string origin_;
};

// Artifact factory uses the original canonical Worker-local storage binding;
// it does not create a separate credential or format-specific transport.
std::shared_ptr<const OssProviderSession> openScopedOssProviderSession(
    const protocol::v2::ObjectStoreExecutionBinding& storage,
    const std::string& workerCaBundle = {});

// Internal provider component: the durable Native multipart owner must
// qualify its original issuance and recovery before exposing this route.
std::unique_ptr<OssSdkMultipartClient> openScopedOssMultipartClient(
    const protocol::v2::ObjectStoreExecutionBinding& storage, std::string_view uri,
    const std::string& workerCaBundle = {});

}  // namespace pangrova::resource
