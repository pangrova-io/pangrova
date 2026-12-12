#pragma once

#include <memory>
#include <mutex>
#include <optional>
#include <string>

#include "engine/resource/oss/OssSdkLease.h"

namespace AlibabaCloud::OSS {
class GeneratePresignedUrlRequest;
class OssClient;
}

namespace pangrova::resource {

// Shared SDK client owner for OSS source and artifact operations. The SDK
// only signs the caller's already prepared request; transport and route
// admission remain responsibilities of the scoped provider implementation.
class OssSdkSigner final {
 public:
  OssSdkSigner(const std::string& endpoint, const std::string& region,
      const std::string& accessKey, const std::string& secretKey,
      const std::string& securityToken, bool pathStyle, bool cname);
  ~OssSdkSigner();
  OssSdkSigner(const OssSdkSigner&) = delete;
  OssSdkSigner& operator=(const OssSdkSigner&) = delete;

  std::optional<std::string> sign(const AlibabaCloud::OSS::GeneratePresignedUrlRequest& request) const;

 private:
  // Destroy the SDK client before releasing the process-wide SDK lease.
  OssSdkLease lease_;
  mutable std::mutex mutex_;
  std::unique_ptr<AlibabaCloud::OSS::OssClient> client_;
};

}  // namespace pangrova::resource
