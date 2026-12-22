#include "engine/resource/oss/OssSdkSigner.h"

#include <alibabacloud/oss/OssClient.h>
#include <alibabacloud/oss/http/HttpClient.h>

#include <stdexcept>

namespace pangrova::resource {
namespace {
namespace sdk = AlibabaCloud::OSS;

// The transport belongs to the scoped provider; the SDK cannot initiate an
// independent backend request through this client.
class LocalSigningOnly final : public sdk::HttpClient {
 public:
  std::shared_ptr<sdk::HttpResponse> makeRequest(const std::shared_ptr<sdk::HttpRequest>&) override {
    throw std::logic_error("Private OSS signer cannot perform transport I/O");
  }
};
}  // namespace

OssSdkSigner::OssSdkSigner(const std::string& endpoint, const std::string& region,
    const std::string& accessKey, const std::string& secretKey,
    const std::string& securityToken, bool pathStyle, bool cname) {
  sdk::ClientConfiguration config;
  config.scheme = sdk::Http::HTTPS;
  config.isPathStyle = pathStyle;
  config.isCname = cname;
  config.signatureVersion = sdk::SignatureVersionType::V4;
  config.httpClient = std::make_shared<LocalSigningOnly>();
  client_ = std::make_unique<sdk::OssClient>(endpoint, accessKey, secretKey, securityToken, config);
  client_->SetRegion(region);
}

OssSdkSigner::~OssSdkSigner() = default;

std::optional<std::string> OssSdkSigner::sign(const sdk::GeneratePresignedUrlRequest& request) const {
  std::lock_guard lock(mutex_);
  const auto result = client_->GeneratePresignedUrl(request);
  if (!result.isSuccess()) return std::nullopt;
  return result.result();
}

}  // namespace pangrova::resource
