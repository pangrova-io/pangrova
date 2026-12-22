#include "engine/resource/s3/S3SdkMultipartClient.h"

#include <aws/core/auth/AWSCredentials.h>
#include <aws/core/client/DefaultRetryStrategy.h>
#include <aws/core/utils/HashingUtils.h>
#include <aws/s3/S3Client.h>
#include <aws/s3/model/AbortMultipartUploadRequest.h>
#include <aws/s3/model/CompleteMultipartUploadRequest.h>
#include <aws/s3/model/CompletedMultipartUpload.h>
#include <aws/s3/model/CompletedPart.h>
#include <aws/s3/model/CreateMultipartUploadRequest.h>
#include <aws/s3/model/GetBucketVersioningRequest.h>
#include <aws/s3/model/HeadObjectRequest.h>
#include <aws/s3/model/ListPartsRequest.h>
#include <aws/s3/model/UploadPartRequest.h>

#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <filesystem>
#include <ios>
#include <regex>
#include <stdexcept>
#include <utility>

namespace pangrova::resource {
namespace {
namespace model = Aws::S3::Model;

// Use the same deployment-owned trust source as the independent range reader.
// No task, storage policy or SDK fixture may supply a different trust path.
const std::string& workerCaBundle() {
  static const std::string bundle = [] {
    const char* value = std::getenv("PANGROVA_NATIVE_S3_CA_BUNDLE");
    if (!value) return std::string{};
    const std::string path(value);
    if (path.size() > 4096 || path.find_first_of("\r\n") != std::string::npos ||
        !std::filesystem::path(path).is_absolute() || !std::filesystem::is_regular_file(path)) {
      throw std::invalid_argument("Invalid Native S3 Worker CA bundle");
    }
    const auto size = std::filesystem::file_size(path);
    if (size == 0 || size > 1024 * 1024) {
      throw std::invalid_argument("Invalid Native S3 Worker CA bundle size");
    }
    return path;
  }();
  return bundle;
}
constexpr uint64_t kMinimumNonfinalBytes = 5ULL * 1024 * 1024;
constexpr uint32_t kMaximumParts = NativeMultipartTransfer::kMaximumObjectBytes / NativeMultipartTransfer::kPartBytes;

std::string plain(const Aws::String& value) { return {value.data(), value.size()}; }

bool validField(const std::string& value, size_t max) {
  return !value.empty() && value.size() <= max &&
      std::none_of(value.begin(), value.end(), [](unsigned char c) { return c < 32 || c == 127; }) &&
      std::any_of(value.begin(), value.end(), [](unsigned char c) { return !std::isspace(c); });
}

model::ServerSideEncryption algorithm(const std::string& encryption) {
  if (encryption == "AES256") return model::ServerSideEncryption::AES256;
  if (encryption == "aws:kms") return model::ServerSideEncryption::aws_kms;
  throw std::invalid_argument("Original S3 multipart encryption is not supported");
}

void requirePolicy(const std::string& region, const std::string& owner,
    const std::string& encryption, const std::string& key) {
  if (owner.size() != 12 || !std::all_of(owner.begin(), owner.end(), [](unsigned char c) { return std::isdigit(c); })) {
    throw std::invalid_argument("S3 multipart requires the declared original bucket owner");
  }
  if (encryption == "AES256" && key.empty()) return;
  static const std::regex kmsArn("arn:[a-z0-9-]+:kms:([a-z0-9-]+):[0-9]{12}:key/[a-zA-Z0-9-]+");
  std::smatch matched;
  if (encryption != "aws:kms" || !std::regex_match(key, matched, kmsArn) || matched[1] != region) {
    throw std::invalid_argument("S3 multipart requires the original explicit encryption and key");
  }
}

template <typename Outcome>
void requireAcknowledged(const Outcome& outcome, const char* operation) {
  if (!outcome.IsSuccess()) throw std::runtime_error(operation);
}

template <typename Receipt>
void requireEncryption(const Receipt& receipt, const std::string& encryption, const std::string& key) {
  if (receipt.GetServerSideEncryption() != algorithm(encryption)
      || plain(receipt.GetSSEKMSKeyId()) != key) {
    throw std::runtime_error("S3 multipart acknowledgement does not report its original encryption");
  }
}

// Some S3 endpoints acknowledge the upload and version without echoing the
// encryption headers. Reject any contradiction here. A version-pinned HEAD
// must still positively prove the exact policy before verification.
template <typename Receipt>
void checkReportedEncryption(const Receipt& receipt, const std::string& encryption, const std::string& key) {
  if (receipt.GetServerSideEncryption() != model::ServerSideEncryption::NOT_SET ||
      !receipt.GetSSEKMSKeyId().empty()) {
    requireEncryption(receipt, encryption, key);
  }
}
}  // namespace

S3SdkMultipartClient::S3SdkMultipartClient(Settings settings, std::string bucket,
    std::string objectKey, std::string uri)
    : bucket_(std::move(bucket)), objectKey_(std::move(objectKey)), uri_(std::move(uri)),
      expectedOwner_(settings.expectedBucketOwner), encryption_(settings.encryption), kmsKey_(settings.kmsKey) {
  requirePolicy(settings.region, expectedOwner_, encryption_, kmsKey_);
  if (!validField(bucket_, 255) || !validField(objectKey_, 8192)
      || uri_ != "s3://" + bucket_ + "/" + objectKey_ || !settings.endpoint.starts_with("https://")
      || settings.region.empty() || settings.accessKey.empty() || settings.secretKey.empty()) {
    throw std::invalid_argument("S3 multipart requires its explicit original scoped client");
  }
  Aws::S3::S3ClientConfiguration config;
  config.endpointOverride = settings.endpoint.c_str();
  config.region = settings.region.c_str();
  config.scheme = Aws::Http::Scheme::HTTPS;
  config.verifySSL = true;
  config.caFile = workerCaBundle().c_str();
  config.useVirtualAddressing = !settings.pathStyle;
  config.payloadSigningPolicy = Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::Always;
  config.followRedirects = Aws::Client::FollowRedirectsPolicy::NEVER;
  config.checksumConfig.requestChecksumCalculation = Aws::Client::RequestChecksumCalculation::WHEN_REQUIRED;
  config.connectTimeoutMs = 5000;
  config.requestTimeoutMs = 20000;
  config.retryStrategy = std::make_shared<Aws::Client::DefaultRetryStrategy>(0, 0);
  Aws::Auth::AWSCredentials credentials(settings.accessKey.c_str(), settings.secretKey.c_str(),
      settings.securityToken.c_str());
  client_ = std::make_unique<Aws::S3::S3Client>(credentials, nullptr, config);
}

S3SdkMultipartClient::~S3SdkMultipartClient() = default;

void S3SdkMultipartClient::requireTarget(const NativeMultipartTarget& target) const {
  if (target.uri != uri_ || target.size == 0 || target.size > NativeMultipartTransfer::kMaximumObjectBytes) {
    throw std::invalid_argument("S3 multipart target differs from its original scoped object");
  }
}

void S3SdkMultipartClient::requireUpload(const NativeMultipartUploadReceipt& upload) const {
  requireTarget(upload.target);
  if (!validField(upload.uploadId, 1024)) throw std::invalid_argument("S3 multipart upload lacks original identity");
}

NativeMultipartUploadReceipt S3SdkMultipartClient::begin(const NativeMultipartTarget& target,
    const std::string& encryption, const std::string& kmsKey) const {
  requireTarget(target);
  if (encryption != encryption_ || kmsKey != kmsKey_) {
    throw std::invalid_argument("S3 multipart must use its originally supplied encryption");
  }
  model::GetBucketVersioningRequest versioning;
  versioning.WithBucket(bucket_.c_str()).WithExpectedBucketOwner(expectedOwner_.c_str());
  auto versioned = client_->GetBucketVersioning(versioning);
  requireAcknowledged(versioned, "S3 multipart original bucket versioning not acknowledged");
  if (versioned.GetResult().GetStatus() != model::BucketVersioningStatus::Enabled) {
    throw std::runtime_error("S3 multipart requires an enabled versioned bucket");
  }
  model::CreateMultipartUploadRequest request;
  request.WithBucket(bucket_.c_str()).WithKey(objectKey_.c_str()).WithExpectedBucketOwner(expectedOwner_.c_str())
      .WithServerSideEncryption(algorithm(encryption_)).WithChecksumAlgorithm(model::ChecksumAlgorithm::CRC32)
      .WithChecksumType(model::ChecksumType::FULL_OBJECT);
  if (!kmsKey_.empty()) request.SetSSEKMSKeyId(kmsKey_.c_str());
  auto result = client_->CreateMultipartUpload(request);
  requireAcknowledged(result, "S3 multipart initiation unacknowledged");
  const auto& receipt = result.GetResult();
  checkReportedEncryption(receipt, encryption_, kmsKey_);
  if (plain(receipt.GetBucket()) != bucket_ || plain(receipt.GetKey()) != objectKey_
      || !validField(plain(receipt.GetUploadId()), 1024)) {
    throw std::runtime_error("S3 multipart lacks its original target acknowledgement");
  }
  return {target, plain(receipt.GetUploadId())};
}

NativeMultipartPartReceipt S3SdkMultipartClient::uploadPart(const NativeMultipartUploadReceipt& upload,
    uint32_t partNumber, const std::shared_ptr<std::iostream>& source, uint64_t size) const {
  requireUpload(upload);
  if (!source || !source->good() || partNumber == 0 || partNumber > kMaximumParts || size == 0
      || size > NativeMultipartTransfer::kPartBytes || size > upload.target.size) {
    throw std::invalid_argument("Invalid original bounded S3 multipart part");
  }
  const auto start = source->tellg();
  if (start < 0) throw std::invalid_argument("S3 multipart requires an exact seekable part");
  source->seekg(0, std::ios::end);
  const auto end = source->tellg();
  source->seekg(start);
  if (!source->good() || end < start || static_cast<uint64_t>(end - start) != size) {
    throw std::invalid_argument("Original S3 multipart part extent differs");
  }
  // The official SDK computes the same CRC32 contract as the shared JVM
  // provider. The already borrowed task buffer is never materialized again.
  const auto checksum = resumedPartChecksum(*source);
  source->clear();
  source->seekg(start);
  if (!source->good() || checksum.empty()) throw std::runtime_error("S3 multipart part checksum unavailable");
  model::UploadPartRequest request;
  request.WithBucket(bucket_.c_str()).WithKey(objectKey_.c_str()).WithExpectedBucketOwner(expectedOwner_.c_str())
      .WithUploadId(upload.uploadId.c_str()).WithPartNumber(static_cast<int>(partNumber))
      .WithContentLength(static_cast<long long>(size)).WithChecksumCRC32(checksum.c_str());
  request.SetBody(source);
  auto result = client_->UploadPart(request);
  requireAcknowledged(result, "S3 multipart part unacknowledged");
  const auto& receipt = result.GetResult();
  checkReportedEncryption(receipt, encryption_, kmsKey_);
  if (!validField(plain(receipt.GetETag()), 256) || plain(receipt.GetChecksumCRC32()) != checksum) {
    throw std::runtime_error("S3 multipart part lacks original checksum and ETag acknowledgement");
  }
  return {upload.uploadId, partNumber, size, plain(receipt.GetETag()), checksum};
}

std::string S3SdkMultipartClient::resumedPartChecksum(std::iostream& source) const {
  const auto crc = Aws::Utils::HashingUtils::CalculateCRC32(source);
  if (crc.GetLength() != 4) throw std::runtime_error("S3 multipart CRC32 unavailable");
  return plain(Aws::Utils::HashingUtils::Base64Encode(crc));
}

NativeMultipartCompletionReceipt S3SdkMultipartClient::complete(const NativeMultipartUploadReceipt& upload,
    std::span<const NativeMultipartPartReceipt> parts) const {
  requireUpload(upload);
  if (parts.empty() || parts.size() > kMaximumParts) throw std::invalid_argument("S3 multipart requires its original parts");
  Aws::Vector<model::CompletedPart> original;
  original.reserve(parts.size());
  uint64_t bytes = 0;
  for (size_t index = 0; index < parts.size(); ++index) {
    const auto& part = parts[index];
    if (part.uploadId != upload.uploadId || part.partNumber != index + 1 || !validField(part.etag, 256)
        || part.size == 0 || part.size > NativeMultipartTransfer::kPartBytes || part.size > upload.target.size - bytes
        || (index + 1 < parts.size() && part.size < kMinimumNonfinalBytes)) {
      throw std::invalid_argument("S3 multipart completion differs from its original ordered parts");
    }
    bytes += part.size;
    model::CompletedPart receipt;
    if (part.checksumCrc32.size() != 8 || !part.checksumCrc32.ends_with("==")) {
      throw std::invalid_argument("Missing S3 multipart part CRC32");
    }
    receipt.WithPartNumber(static_cast<int>(part.partNumber)).WithETag(part.etag.c_str())
        .WithChecksumCRC32(part.checksumCrc32.c_str());
    original.push_back(std::move(receipt));
  }
  if (bytes != upload.target.size) throw std::invalid_argument("S3 multipart original length differs");
  model::CompletedMultipartUpload completed;
  completed.WithParts(std::move(original));
  model::CompleteMultipartUploadRequest request;
  request.WithBucket(bucket_.c_str()).WithKey(objectKey_.c_str()).WithExpectedBucketOwner(expectedOwner_.c_str())
      .WithUploadId(upload.uploadId.c_str()).WithMultipartUpload(std::move(completed))
      .WithChecksumType(model::ChecksumType::FULL_OBJECT).WithIfNoneMatch("*")
      .WithMpuObjectSize(static_cast<long long>(upload.target.size));
  auto result = client_->CompleteMultipartUpload(request);
  requireAcknowledged(result, "S3 multipart completion unacknowledged");
  const auto& receipt = result.GetResult();
  checkReportedEncryption(receipt, encryption_, kmsKey_);
  const auto version = plain(receipt.GetVersionId());
  if (plain(receipt.GetBucket()) != bucket_ || plain(receipt.GetKey()) != objectKey_
      || !validField(plain(receipt.GetETag()), 256) || !validField(version, 1024)
      || version == "null" || version.find(' ') != std::string::npos) {
    throw std::runtime_error("S3 multipart completion lacks original immutable acknowledgement");
  }
  return {upload, version, plain(receipt.GetETag())};
}

void S3SdkMultipartClient::verifyCompletedPolicy(const NativeMultipartCompletionReceipt& completion) const {
  requireUpload(completion.upload);
  if (!validField(completion.versionId, 1024) || completion.versionId == "null" ||
      !validField(completion.etag, 256)) {
    throw std::invalid_argument("Missing original S3 version or ETag");
  }
  model::HeadObjectRequest request;
  request.WithBucket(bucket_.c_str()).WithKey(objectKey_.c_str()).WithExpectedBucketOwner(expectedOwner_.c_str())
      .WithVersionId(completion.versionId.c_str()).WithIfMatch(completion.etag.c_str());
  const auto result = client_->HeadObject(request);
  requireAcknowledged(result, "S3 multipart encryption observation unacknowledged");
  const auto& observed = result.GetResult();
  if (plain(observed.GetVersionId()) != completion.versionId || plain(observed.GetETag()) != completion.etag ||
      observed.GetContentLength() != static_cast<long long>(completion.upload.target.size)) {
    throw std::runtime_error("S3 multipart encryption observation differs from its original object");
  }
  requireEncryption(observed, encryption_, kmsKey_);
}

void S3SdkMultipartClient::abort(const NativeMultipartUploadReceipt& upload) const {
  requireUpload(upload);
  model::AbortMultipartUploadRequest request;
  request.WithBucket(bucket_.c_str()).WithKey(objectKey_.c_str()).WithUploadId(upload.uploadId.c_str())
      .WithExpectedBucketOwner(expectedOwner_.c_str());
  requireAcknowledged(client_->AbortMultipartUpload(request), "S3 multipart abort unacknowledged");
  model::ListPartsRequest observation;
  observation.WithBucket(bucket_.c_str()).WithKey(objectKey_.c_str()).WithUploadId(upload.uploadId.c_str())
      .WithExpectedBucketOwner(expectedOwner_.c_str()).WithMaxParts(1);
  const auto absent = client_->ListParts(observation);
  if (absent.IsSuccess() || absent.GetError().GetErrorType() != Aws::S3::S3Errors::NO_SUCH_UPLOAD) {
    throw std::runtime_error("S3 multipart abort lacks independent absence observation");
  }
}

}  // namespace pangrova::resource
