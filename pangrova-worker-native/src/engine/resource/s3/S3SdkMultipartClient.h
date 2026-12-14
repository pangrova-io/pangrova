#pragma once

#include <iosfwd>
#include <memory>
#include <span>
#include <string>

#include "engine/resource/NativeMultipartTransfer.h"

namespace Aws::S3 { class S3Client; }

namespace pangrova::resource {

// Official S3 SDK transport for one already resolved exact object. The
// existing Native S3 runtime owns AWS SDK initialization and shutdown; this
// component owns only its scoped client. It cannot supply a storage grant.
class S3SdkMultipartClient final : public ScopedMultipartTransport {
 public:
  struct Settings {
    std::string endpoint;
    std::string region;
    std::string accessKey;
    std::string secretKey;
    std::string securityToken;
    bool pathStyle;
    std::string expectedBucketOwner;
    std::string encryption;
    std::string kmsKey;
  };

  S3SdkMultipartClient(Settings settings, std::string bucket, std::string objectKey, std::string uri);
  ~S3SdkMultipartClient() override;
  S3SdkMultipartClient(const S3SdkMultipartClient&) = delete;
  S3SdkMultipartClient& operator=(const S3SdkMultipartClient&) = delete;

  NativeMultipartUploadReceipt begin(const NativeMultipartTarget& target,
      const std::string& encryption, const std::string& kmsKey = {}) const override;
  NativeMultipartPartReceipt uploadPart(const NativeMultipartUploadReceipt& upload, uint32_t partNumber,
      const std::shared_ptr<std::iostream>& source, uint64_t size) const override;
  NativeMultipartCompletionReceipt complete(const NativeMultipartUploadReceipt& upload,
      std::span<const NativeMultipartPartReceipt> parts) const override;
  std::string resumedPartChecksum(std::iostream& source) const override;
  void verifyCompletedPolicy(const NativeMultipartCompletionReceipt& completion) const override;
  void abort(const NativeMultipartUploadReceipt& upload) const override;

 private:
  void requireTarget(const NativeMultipartTarget& target) const;
  void requireUpload(const NativeMultipartUploadReceipt& upload) const;

  const std::string bucket_;
  const std::string objectKey_;
  const std::string uri_;
  const std::string expectedOwner_;
  const std::string encryption_;
  const std::string kmsKey_;
  std::unique_ptr<Aws::S3::S3Client> client_;
};

}  // namespace pangrova::resource
