#pragma once

#include <iosfwd>
#include <memory>
#include <span>
#include <string>

#include "engine/resource/NativeMultipartTransfer.h"
#include "engine/resource/oss/OssSdkLease.h"

namespace AlibabaCloud::OSS { class OssClient; }

namespace pangrova::resource {

// The official SDK transport for one validated exact object route. A
// durable caller owns initiation, ordered part and completion evidence;
// this transport never invents an upload, retries an uncertain mutation,
// or uses current-key observation to supply a completion receipt.
class OssSdkMultipartClient final : public ScopedMultipartTransport {
 public:
  struct Settings {
    std::string endpoint;
    std::string region;
    std::string accessKey;
    std::string secretKey;
    std::string securityToken;
    std::string caFile;
    bool pathStyle;
    bool cname;
  };

  OssSdkMultipartClient(Settings settings, std::string bucket, std::string objectKey, std::string uri);
  ~OssSdkMultipartClient() override;
  OssSdkMultipartClient(const OssSdkMultipartClient&) = delete;
  OssSdkMultipartClient& operator=(const OssSdkMultipartClient&) = delete;

  NativeMultipartUploadReceipt begin(const NativeMultipartTarget& target,
      const std::string& encryption, const std::string& kmsKey = {}) const override;
  NativeMultipartPartReceipt uploadPart(const NativeMultipartUploadReceipt& upload, uint32_t partNumber,
      const std::shared_ptr<std::iostream>& source, uint64_t size) const override;
  NativeMultipartCompletionReceipt complete(const NativeMultipartUploadReceipt& upload,
      std::span<const NativeMultipartPartReceipt> parts) const override;
  void abort(const NativeMultipartUploadReceipt& upload) const override;

 private:
  void requireTarget(const NativeMultipartTarget& target) const;
  void requireUpload(const NativeMultipartUploadReceipt& upload) const;
  // The SDK client must die before its process-wide initialized lease.
  OssSdkLease lease_;
  const std::string bucket_;
  const std::string objectKey_;
  const std::string uri_;
  std::unique_ptr<AlibabaCloud::OSS::OssClient> client_;
};

}  // namespace pangrova::resource
