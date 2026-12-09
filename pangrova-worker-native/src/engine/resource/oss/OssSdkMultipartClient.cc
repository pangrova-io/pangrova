#include "engine/resource/oss/OssSdkMultipartClient.h"

#include <alibabacloud/oss/OssClient.h>
#include <alibabacloud/oss/client/RetryStrategy.h>

#include <algorithm>
#include <cctype>
#include <istream>
#include <stdexcept>
#include <utility>

namespace pangrova::resource {
namespace {
namespace sdk = AlibabaCloud::OSS;

constexpr uint32_t kMaximumParts = 10000;
constexpr uint64_t kMinimumNonfinalBytes = 5ULL * 1024 * 1024;
// Existing Native prepared payload budget, not the maximum provider part.
constexpr uint64_t kMaximumPartBytes = 64ULL * 1024 * 1024;

class Once final : public sdk::RetryStrategy {
 public:
  bool shouldRetry(const sdk::Error&, long) const override { return false; }
  long calcDelayTimeMs(const sdk::Error&, long) const override { return 0; }
};

bool validField(const std::string& field, size_t maximum) {
  return !field.empty() && field.size() <= maximum
      && std::none_of(field.begin(), field.end(), [](unsigned char c) { return c < 32 || c == 127; })
      && std::any_of(field.begin(), field.end(), [](unsigned char c) { return !std::isspace(c); });
}

template <typename Outcome>
void requireAcknowledged(const Outcome& outcome, const char* operation) {
  if (!outcome.isSuccess()) throw std::runtime_error(operation);
}
}  // namespace

OssSdkMultipartClient::OssSdkMultipartClient(Settings settings, std::string bucket,
    std::string objectKey, std::string uri)
    : bucket_(std::move(bucket)), objectKey_(std::move(objectKey)), uri_(std::move(uri)) {
  sdk::ClientConfiguration config;
  config.scheme = sdk::Http::HTTPS;
  config.verifySSL = true;
  config.caFile = settings.caFile;
  config.isPathStyle = settings.pathStyle;
  config.isCname = settings.cname;
  config.signatureVersion = sdk::SignatureVersionType::V4;
  config.retryStrategy = std::make_shared<Once>();
  config.enableDateSkewAdjustment = false;
  config.connectTimeoutMs = 5000;
  config.requestTimeoutMs = 20000;
  client_ = std::make_unique<sdk::OssClient>(settings.endpoint, settings.accessKey, settings.secretKey,
      settings.securityToken, config);
  client_->SetRegion(settings.region);
}

OssSdkMultipartClient::~OssSdkMultipartClient() = default;

void OssSdkMultipartClient::requireTarget(const NativeMultipartTarget& target) const {
  if (target.uri != uri_ || target.size == 0 || target.size > kMaximumPartBytes * kMaximumParts) {
    throw std::invalid_argument("Native multipart target differs from its validated original route");
  }
}

void OssSdkMultipartClient::requireUpload(const NativeMultipartUploadReceipt& upload) const {
  requireTarget(upload.target);
  if (!validField(upload.uploadId, 4096)) {
    throw std::invalid_argument("Native multipart requires the original upload acknowledgement");
  }
}

NativeMultipartUploadReceipt OssSdkMultipartClient::begin(const NativeMultipartTarget& target,
    const std::string& encryption, const std::string& kmsKey) const {
  requireTarget(target);
  if ((encryption != "AES256" && encryption != "KMS") ||
      (encryption == "AES256" && !kmsKey.empty()) || (encryption == "KMS" && kmsKey.empty())) {
    throw std::invalid_argument("Native multipart requires the original explicit encryption policy");
  }
  auto versioning = client_->GetBucketVersioning(sdk::GetBucketVersioningRequest(bucket_));
  requireAcknowledged(versioning, "OSS multipart versioning observation failed");
  if (versioning.result().Status() != sdk::VersioningStatus::Enabled) {
    throw std::runtime_error("OSS multipart requires a versioned target");
  }
  sdk::InitiateMultipartUploadRequest request(bucket_, objectKey_);
  request.MetaData().addHeader("x-oss-server-side-encryption", encryption);
  if (!kmsKey.empty()) request.MetaData().addHeader("x-oss-server-side-encryption-key-id", kmsKey);
  auto result = client_->InitiateMultipartUpload(request);
  requireAcknowledged(result, "OSS multipart initiation unacknowledged");
  const auto& receipt = result.result();
  if (receipt.Bucket() != bucket_ || receipt.Key() != objectKey_ || !validField(receipt.UploadId(), 4096)) {
    throw std::runtime_error("OSS multipart initiation lacks its original target acknowledgement");
  }
  return {target, receipt.UploadId()};
}

NativeMultipartPartReceipt OssSdkMultipartClient::uploadPart(const NativeMultipartUploadReceipt& upload,
    uint32_t partNumber, const std::shared_ptr<std::iostream>& source, uint64_t size) const {
  requireUpload(upload);
  if (partNumber == 0 || partNumber > kMaximumParts || size == 0 || size > kMaximumPartBytes ||
      size > upload.target.size || !source || !source->good()) {
    throw std::invalid_argument("Invalid bounded original multipart part");
  }
  // The prepared caller-owned part must be a seekable exact bounded view.
  // Seeking measures its extent without reading or copying the payload.
  const auto start = source->tellg();
  if (start < 0) throw std::invalid_argument("Native multipart requires a prepared seekable part");
  source->seekg(0, std::ios::end);
  const auto end = source->tellg();
  source->seekg(start);
  if (!source->good() || end < start || static_cast<uint64_t>(end - start) != size) {
    throw std::invalid_argument("Native multipart part differs from its prepared length");
  }
  sdk::UploadPartRequest request(bucket_, objectKey_, static_cast<int>(partNumber), upload.uploadId, source);
  request.setContentLength(size);
  auto result = client_->UploadPart(request);
  requireAcknowledged(result, "OSS multipart part unacknowledged");
  if (!validField(result.result().ETag(), 4096)) {
    throw std::runtime_error("OSS multipart part lacks its original acknowledgement");
  }
  return {upload.uploadId, partNumber, size, result.result().ETag()};
}

NativeMultipartCompletionReceipt OssSdkMultipartClient::complete(const NativeMultipartUploadReceipt& upload,
    std::span<const NativeMultipartPartReceipt> parts) const {
  requireUpload(upload);
  if (parts.empty() || parts.size() > kMaximumParts) {
    throw std::invalid_argument("Multipart completion requires acknowledged parts");
  }
  uint64_t bytes = 0;
  sdk::PartList original;
  for (size_t i = 0; i < parts.size(); ++i) {
    const auto& part = parts[i];
    if (part.uploadId != upload.uploadId || part.partNumber != i + 1 || !validField(part.etag, 4096)
        || part.size == 0 || part.size > kMaximumPartBytes || part.size > upload.target.size - bytes
        || (i + 1 < parts.size() && part.size < kMinimumNonfinalBytes)) {
      throw std::invalid_argument("Multipart completion differs from its original ordered receipts");
    }
    bytes += part.size;
    original.emplace_back(static_cast<int32_t>(part.partNumber), part.etag);
  }
  if (bytes != upload.target.size) {
    throw std::invalid_argument("Multipart completion differs from its original exact length");
  }
  sdk::CompleteMultipartUploadRequest request(bucket_, objectKey_, original, upload.uploadId);
  auto result = client_->CompleteMultipartUpload(request);
  requireAcknowledged(result, "OSS multipart completion unacknowledged");
  const auto& receipt = result.result();
  if (receipt.Bucket() != bucket_ || receipt.Key() != objectKey_ || !validField(receipt.ETag(), 4096)
      || !validField(receipt.VersionId(), 1024) || receipt.VersionId() == "null"
      || receipt.VersionId().find(' ') != std::string::npos) {
    throw std::runtime_error("OSS multipart completion lacks its original immutable version acknowledgement");
  }
  return {upload, receipt.VersionId(), receipt.ETag()};
}

void OssSdkMultipartClient::abort(const NativeMultipartUploadReceipt& upload) const {
  requireUpload(upload);
  sdk::AbortMultipartUploadRequest request(bucket_, objectKey_, upload.uploadId);
  requireAcknowledged(client_->AbortMultipartUpload(request), "OSS multipart abort unacknowledged");
}

}  // namespace pangrova::resource
