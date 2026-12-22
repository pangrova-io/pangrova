#include "engine/resource/oss/OssScopedVersionReader.h"
#include "engine/resource/oss/OssSdkSigner.h"
#include "engine/resource/oss/OssProviderSession.h"
#include "engine/resource/oss/OssSdkMultipartClient.h"
#include "engine/resource/oss/OssPutReceipt.h"
#include "engine/resource/oss/OssVersionedPutBody.h"
#include "engine/resource/oss/WorkerOssTrust.h"

#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/FileContentIdentity.h"
#include "engine/split/ExactSourceIdentity.h"

#include <alibabacloud/oss/OssClient.h>
#include <curl/curl.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <cstring>
#include <ctime>
#include <exception>
#include <span>
#include <stdexcept>
#include <string_view>

namespace pangrova::resource {
namespace {
namespace sdk = AlibabaCloud::OSS;
namespace pb = protocol::v2;
constexpr size_t kHeaderLimit = 16 * 1024;

[[noreturn]] void invalidScope() {
  throw std::invalid_argument("Invalid exact Native OSS storage authority");
}
bool clean(std::string_view value, size_t max) {
  return !value.empty() && value.size() <= max
      && std::none_of(value.begin(), value.end(), [](unsigned char c) { return c < 32 || c == 127; })
      && std::any_of(value.begin(), value.end(), [](unsigned char c) { return c > 32; });
}
bool label(std::string_view value) {
  return !value.empty() && value.size() <= 63 && value.front() != '-' && value.back() != '-'
      && std::all_of(value.begin(), value.end(),
          [](char c) { return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-'; });
}
bool hostLabels(std::string_view value) {
  while (true) {
    const auto separator = value.find('.');
    if (!label(value.substr(0, separator))) return false;
    if (separator == std::string_view::npos) return true;
    value.remove_prefix(separator + 1);
  }
}

// Signer's actual destination must match the independently admitted HTTPS
// origin, not a URL supplied in a task. No custom path or userinfo is accepted.
std::string exactOrigin(std::string_view endpoint, std::string_view bucket,
    const ExactObjectRoute& route) {
  if (!clean(endpoint, 4096) || !endpoint.starts_with("https://")) invalidScope();
  endpoint.remove_prefix(8);
  if (endpoint.ends_with('/')) {
    if (route.cname()) invalidScope();
    endpoint.remove_suffix(1);
  }
  const auto separator = endpoint.find(':');
  const auto host = endpoint.substr(0, separator);
  if (host.size() > 253 || !hostLabels(host) || (route.cname() && host.find('.') == host.npos)) invalidScope();
  if (separator != std::string_view::npos) {
    const auto port = endpoint.substr(separator + 1);
    unsigned number = 0;
    const auto [end, error] = std::from_chars(port.data(), port.data() + port.size(), number);
    if (error != std::errc{} || end != port.data() + port.size() || !number || number > 65535) {
      invalidScope();
    }
  }
  const std::string bare = "https://" + std::string(endpoint);
  std::unique_ptr<CURLU, decltype(&curl_url_cleanup)> parsed(curl_url(), curl_url_cleanup);
  char* value = nullptr;
  if (!parsed || curl_url_set(parsed.get(), CURLUPART_URL, bare.c_str(), 0) != CURLUE_OK
      || curl_url_get(parsed.get(), CURLUPART_HOST, &value, 0) != CURLUE_OK) invalidScope();
  std::unique_ptr<char, decltype(&curl_free)> normalized(value, curl_free);
  if (host != normalized.get() || (!route.pathStyle() && host.find_first_not_of("0123456789.") == host.npos)) {
    invalidScope();
  }
  return route.pathStyle() || route.cname() ? bare
      : "https://" + std::string(bucket) + "." + std::string(endpoint);
}

bool equalHeader(std::string_view value, std::string_view lower) {
  if (value.size() != lower.size()) return false;
  for (size_t i = 0; i < value.size(); ++i) {
    auto c = value[i];
    if (c >= 'A' && c <= 'Z') c = static_cast<char>(c + ('a' - 'A'));
    if (c != lower[i]) return false;
  }
  return true;
}
std::string_view trim(std::string_view value) {
  const auto first = value.find_first_not_of(" \t\r\n");
  return first == value.npos ? std::string_view{}
      : value.substr(first, value.find_last_not_of(" \t\r\n") - first + 1);
}
RangeStatus readStatus(const ScopedRangeReadContext& context) noexcept {
  if (ScopedRangeReadContext::Clock::now() >= context.deadline) return RangeStatus::DEADLINE;
  try { return context.stopped && context.stopped() ? RangeStatus::REVOKED : RangeStatus::OK; }
  catch (...) { return RangeStatus::REVOKED; }
}
void requireActive(const ScopedRangeReadContext& context) {
  const auto status = readStatus(context);
  if (status != RangeStatus::OK) throw ScopedRangeReadError(status);
}
// Bounded metadata fields are captured only in HEAD mode, never allocated
// in the range hot path or synthesized from the requested receipt.
struct StatHeaders {
  std::array<char, 1024> version{};
  std::array<char, 4096> etag{};
  std::array<char, 128> lastModified{};
  size_t versionLength = 0, etagLength = 0;
  uint64_t size = 0;
};
struct Transfer {
  const ScopedRangeReadContext& context;
  std::span<char> destination;
  std::string length, range;
  std::string_view version;
  StatHeaders* metadata = nullptr;
  const OssEncryptionPolicy* encryption = nullptr;
  size_t headerBytes = 0, used = 0;
  RangeStatus failure = RangeStatus::TRANSPORT;
  unsigned matched = 0;
  bool status = false, admitted = false;
};
size_t responseHeader(char* data, size_t size, size_t count, void* context) noexcept {
  auto& transfer = *static_cast<Transfer*>(context);
  transfer.failure = RangeStatus::RESPONSE;
  if (readStatus(transfer.context) != RangeStatus::OK || size != 1
      || count > kHeaderLimit - transfer.headerBytes) return 0;
  transfer.headerBytes += count;
  const auto header = trim({data, count});
  if (header.starts_with("HTTP/")) {
    const auto separator = header.find(' ');
    if (transfer.status || separator == header.npos) return 0;
    const auto code = trim(header.substr(separator + 1));
    const auto status = code.substr(0, code.find(' '));
    if (status == "401" || status == "403") {
      transfer.failure = RangeStatus::AUTHORIZATION;
      return 0;
    }
    if (status != (transfer.metadata ? "200" : "206")) return 0;
    transfer.status = true;
    return count;
  }
  if (!transfer.status || transfer.admitted) return 0;
  if (header.empty()) {
    unsigned required = transfer.metadata ? 21U : 7U;  // length, version, actual modified; or range.
    if (transfer.encryption) {
      required |= 64U;  // actual encryption algorithm
      if (!transfer.encryption->kmsKeyId().empty()) required |= 128U;  // actual KMS key
    }
    transfer.admitted = (transfer.matched & required) == required;
    if (transfer.admitted) transfer.failure = RangeStatus::TRANSPORT;
    return transfer.admitted ? count : 0;
  }
  const auto separator = header.find(':');
  if (separator == header.npos || separator == 0 || data[0] == ' ' || data[0] == '\t') return 0;
  const auto name = header.substr(0, separator);
  const auto value = trim(header.substr(separator + 1));
  unsigned bit = 0;
  if (equalHeader(name, "content-length")) {
    if (value != transfer.length) return 0;
    if (auto* metadata = transfer.metadata) {
      const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), metadata->size);
      if (error != std::errc{} || end != value.data() + value.size()) return 0;
    }
    bit = 1;
  } else if (equalHeader(name, "content-range")) {
    if (transfer.metadata || value != transfer.range) return 0;
    bit = 2;
  } else if (equalHeader(name, "x-oss-version-id")) {
    if (value != transfer.version) return 0;
    if (auto* metadata = transfer.metadata) {
      if (value.empty() || value.size() > metadata->version.size()) return 0;
      std::copy(value.begin(), value.end(), metadata->version.begin());
      metadata->versionLength = value.size();
    }
    bit = 4;
  } else if (transfer.metadata && equalHeader(name, "last-modified")) {
    auto& target = transfer.metadata->lastModified;
    if (!clean(value, target.size() - 1)) return 0;
    std::copy(value.begin(), value.end(), target.begin());
    bit = 16;
  } else if (transfer.metadata && equalHeader(name, "etag")) {
    auto& metadata = *transfer.metadata;
    if (!clean(value, metadata.etag.size()) || value == "*") return 0;
    std::copy(value.begin(), value.end(), metadata.etag.begin());
    metadata.etagLength = value.size();
    bit = 32;
  } else if (transfer.metadata && transfer.encryption &&
      equalHeader(name, "x-oss-server-side-encryption")) {
    if (value != transfer.encryption->algorithm()) return 0;
    bit = 64;
  } else if (transfer.metadata && transfer.encryption &&
      equalHeader(name, "x-oss-server-side-encryption-key-id")) {
    if (value != transfer.encryption->kmsKeyId()) return 0;
    bit = 128;
  } else if (equalHeader(name, "transfer-encoding")) {
    return 0;
  } else if (equalHeader(name, "content-encoding")) {
    if (!equalHeader(value, "identity")) return 0;
    bit = 8;
  }
  if (transfer.matched & bit) return 0;
  transfer.matched |= bit;
  return count;
}
size_t responseBody(char* data, size_t size, size_t count, void* context) noexcept {
  auto& transfer = *static_cast<Transfer*>(context);
  if (transfer.metadata || readStatus(transfer.context) != RangeStatus::OK || !transfer.admitted || size != 1
      || count > transfer.destination.size() - transfer.used) return 0;
  std::memcpy(transfer.destination.data() + transfer.used, data, count);
  transfer.used += count;
  return count;
}
int progress(void* context, curl_off_t, curl_off_t, curl_off_t, curl_off_t) noexcept {
  return readStatus(static_cast<Transfer*>(context)->context) == RangeStatus::OK ? 0 : 1;
}

std::chrono::sys_seconds observedLastModified(const StatHeaders& metadata) {
  // Require the provider's complete IMF-fixdate, never a missing/default or
  // relative date. libcurl is the existing HTTP date decoder.
  const std::string_view date(metadata.lastModified.data());
  constexpr std::string_view shape = "aaa, dd aaa dddd dd:dd:dd GMT";
  if (date.size() != shape.size()) throw ScopedRangeReadError(RangeStatus::RESPONSE);
  for (size_t i = 0; i < shape.size(); ++i) {
    const char symbol = shape[i];
    const char actual = date[i];
    const bool valid = symbol == 'a' ? ((actual >= 'A' && actual <= 'Z') || (actual >= 'a' && actual <= 'z'))
        : symbol == 'd' ? (actual >= '0' && actual <= '9') : actual == symbol;
    if (!valid) throw ScopedRangeReadError(RangeStatus::RESPONSE);
  }
  const auto seconds = curl_getdate(metadata.lastModified.data(), nullptr);
  if (seconds == static_cast<time_t>(-1)) throw ScopedRangeReadError(RangeStatus::RESPONSE);
  return std::chrono::sys_seconds{std::chrono::seconds{seconds}};
}

}  // namespace

class OssScopedVersionReader final : public ScopedObjectVersionReader {
 public:
  OssScopedVersionReader(std::string objectKey, std::string version, uint64_t size,
      std::shared_ptr<const OssProviderSession> session,
      std::optional<OssEncryptionPolicy> encryption = std::nullopt)
      : objectKey_(std::move(objectKey)), version_(std::move(version)), size_(size),
        session_(std::move(session)), encryption_(std::move(encryption)) {
  }

  void readRange(uint64_t offset, uint64_t count, char* destination,
      const ScopedRangeReadContext& requested) const override {
    using Clock = ScopedRangeReadContext::Clock;
    auto context = requested;
    context.deadline = std::min(context.deadline, Clock::now() + std::chrono::seconds(30));
    requireExactReadRange(size_, offset, count);
    if (!destination || count == 0 || count > kExactReadRangeBytes) {
      throw ScopedRangeReadError(RangeStatus::INVALID_RANGE);
    }
    requireActive(context);
    const auto interval = std::to_string(offset) + "-" + std::to_string(offset + count - 1);
    Transfer transfer{context, std::span<char>(destination, static_cast<size_t>(count)),
        std::to_string(count), "bytes " + interval + "/" + std::to_string(size_), version_};
    perform(transfer, interval);
  }

  ObservedObjectStat statExact(const ScopedRangeReadContext& requested) const override {
    using Clock = ScopedRangeReadContext::Clock;
    if (!requested.stopped || !requested.beforeCall || requested.deadline == Clock::time_point::max()) {
      throw ScopedRangeReadError(RangeStatus::UNSUPPORTED);
    }
    auto context = requested;
    context.deadline = std::min(context.deadline, Clock::now() + std::chrono::seconds(30));
    requireActive(context);
    StatHeaders metadata;
    Transfer transfer{context, {}, std::to_string(size_), {}, version_, &metadata,
        encryption_ ? &*encryption_ : nullptr};
    perform(transfer, {});
    std::optional<std::string> etag;
    if (metadata.etagLength) etag.emplace(metadata.etag.data(), metadata.etagLength);
    return ObservedObjectStat(std::string(metadata.version.data(), metadata.versionLength), metadata.size,
        observedLastModified(metadata), std::move(etag));
  }

 private:
  void perform(Transfer& transfer, const std::string& interval) const {
    using Clock = ScopedRangeReadContext::Clock;
    const auto& context = transfer.context;
    requireActive(context);
    const auto seconds = std::chrono::duration_cast<std::chrono::seconds>(context.deadline - Clock::now()).count();
    if (seconds <= 0) throw ScopedRangeReadError(RangeStatus::DEADLINE);
    const bool metadata = transfer.metadata != nullptr;
    sdk::GeneratePresignedUrlRequest request(session_->bucket(), objectKey_, metadata ? sdk::Http::Head : sdk::Http::Get);
    request.setVersionId(version_);
    request.setExpires(std::time(nullptr) + seconds);
    if (!metadata) request.HttpMetaData()["x-oss-range-behavior"] = "standard";
    // Official SDK owns the signing algorithm. Presigned URL is an in-process
    // bearer for the original version; never log, return, or expose it.
    const auto signedUrl = session_->sign(request);
    using Curl = std::unique_ptr<CURL, decltype(&curl_easy_cleanup)>;
    using Headers = std::unique_ptr<curl_slist, decltype(&curl_slist_free_all)>;
    Curl curl(curl_easy_init(), curl_easy_cleanup);
    if (!curl) throw ScopedRangeReadError(RangeStatus::TRANSPORT);
    Headers headers(curl_slist_append(nullptr, metadata ? "Accept-Encoding: identity"
        : "x-oss-range-behavior: standard"), curl_slist_free_all);
    if (!headers) throw std::bad_alloc();
    if (!metadata) {
      auto* extended = curl_slist_append(headers.get(), "Accept-Encoding: identity");
      if (!extended) throw std::bad_alloc();
      (void)headers.release();
      headers.reset(extended);
    }
    auto opt = [&](CURLoption option, auto value) {
      if (curl_easy_setopt(curl.get(), option, value) != CURLE_OK) {
        throw ScopedRangeReadError(RangeStatus::TRANSPORT);
      }
    };
    opt(CURLOPT_URL, signedUrl.c_str());
    opt(CURLOPT_PROTOCOLS_STR, "https");
    opt(CURLOPT_PROXY, "");
    opt(CURLOPT_NETRC, static_cast<long>(CURL_NETRC_IGNORED));
    opt(CURLOPT_FOLLOWLOCATION, 0L);
    opt(CURLOPT_SSL_VERIFYPEER, 1L);
    opt(CURLOPT_SSL_VERIFYHOST, 2L);
    opt(CURLOPT_SSLVERSION, static_cast<long>(CURL_SSLVERSION_TLSv1_2));
    if (!session_->workerCaBundle().empty()) opt(CURLOPT_CAINFO, session_->workerCaBundle().c_str());
    opt(CURLOPT_NOSIGNAL, 1L);
    // No hidden replay of a stale pooled connection or HTTP/2 stream.
    // This first private cohort favors a provable single provider call over pooling.
    opt(CURLOPT_HTTP_VERSION, static_cast<long>(CURL_HTTP_VERSION_1_1));
    opt(CURLOPT_FRESH_CONNECT, 1L);
    opt(CURLOPT_FORBID_REUSE, 1L);
    opt(CURLOPT_HTTP_CONTENT_DECODING, 0L);
    opt(CURLOPT_NOPROGRESS, 0L);
    opt(CURLOPT_XFERINFOFUNCTION, progress);
    opt(CURLOPT_XFERINFODATA, &transfer);
    if (metadata) {
      opt(CURLOPT_NOBODY, 1L);
    } else {
      opt(CURLOPT_RANGE, interval.c_str());
      opt(CURLOPT_MAXFILESIZE_LARGE, static_cast<curl_off_t>(transfer.destination.size()));
    }
    opt(CURLOPT_HTTPHEADER, headers.get());
    opt(CURLOPT_HEADERFUNCTION, responseHeader);
    opt(CURLOPT_HEADERDATA, &transfer);
    opt(CURLOPT_WRITEFUNCTION, responseBody);
    opt(CURLOPT_WRITEDATA, &transfer);
    requireActive(context);
    if (context.beforeCall) context.beforeCall();
    const auto milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>(
        context.deadline - Clock::now()).count();
    if (milliseconds <= 0) throw ScopedRangeReadError(RangeStatus::DEADLINE);
    opt(CURLOPT_CONNECTTIMEOUT_MS, static_cast<long>(std::min<int64_t>(5000, milliseconds)));
    opt(CURLOPT_TIMEOUT_MS, static_cast<long>(milliseconds));
    const auto result = curl_easy_perform(curl.get());
    if (result == CURLE_OK && transfer.status && transfer.admitted
        && transfer.used == transfer.destination.size()) return;
    // A failed read cannot publish partially observed bytes. The transfer is
    // joined and the caller retains its memory until this function returns.
    if (transfer.used) std::fill_n(transfer.destination.data(), transfer.used, char{0});
    const auto status = readStatus(context);
    if (status != RangeStatus::OK) throw ScopedRangeReadError(status);
    throw ScopedRangeReadError(result == CURLE_OPERATION_TIMEDOUT ? RangeStatus::DEADLINE : transfer.failure);
  }

  const std::string objectKey_, version_;
  const uint64_t size_;
  const std::shared_ptr<const OssProviderSession> session_;
  const std::optional<OssEncryptionPolicy> encryption_;
};

namespace {
std::unique_ptr<ScopedObjectVersionReader> openOssReader(std::string objectKey,
    std::string version, uint64_t size, ExactObjectRoute route,
    const pb::ObjectStoreExecutionBinding& storage, const std::string& workerCaBundle) {
  const auto uri = "oss://" + route.bucket + "/" + objectKey;
  auto session = std::make_shared<OssProviderSession>(std::move(route), storage, workerCaBundle);
  return session->openVersion(uri, std::move(version), size);
}

}  // namespace

OssEncryptionPolicy::OssEncryptionPolicy(std::string algorithm, std::string kmsKeyId)
    : algorithm_(std::move(algorithm)), kmsKeyId_(std::move(kmsKeyId)) {
  if ((algorithm_ != "AES256" && algorithm_ != "KMS")
      || (algorithm_ == "AES256" && !kmsKeyId_.empty())
      || (algorithm_ == "KMS" && (!clean(kmsKeyId_, 4096) || trim(kmsKeyId_) != kmsKeyId_))) {
    throw std::invalid_argument("Native OSS requires its original explicit encryption policy");
  }
}

OssProviderSession::OssProviderSession(ExactObjectRoute route,
    const pb::ObjectStoreExecutionBinding& storage, std::string workerCaBundle)
    : route_(std::move(route)), warehouse_(storage.warehouse_uri()),
      workerCaBundle_(workerOssCaBundle(std::move(workerCaBundle))),
      signer_([&] {
        const auto& settings = storage.oss();
        if (!route_.tls || route_.bucket.size() < 3 || !label(route_.bucket) || !label(route_.region)
            || !clean(settings.access_key(), 4096) || !clean(settings.secret_key(), 4096)
            || (!settings.security_token().empty() && !clean(settings.security_token(), 4096))
            || (!workerCaBundle_.empty() && (!clean(workerCaBundle_, 4096) || workerCaBundle_.front() != '/'))) {
          invalidScope();
        }
        return std::make_unique<OssSdkSigner>(route_.endpoint, route_.region,
            settings.access_key(), settings.secret_key(), settings.security_token(), route_.pathStyle(), route_.cname());
      }()),
      origin_(exactOrigin(route_.endpoint, route_.bucket, route_)) {
}

OssProviderSession::~OssProviderSession() = default;

std::string OssProviderSession::requireObjectKey(std::string_view uri) const {
  const auto [bucket, key] = requireExactObjectLocation(pb::ExactObjectRevisionRef::PROVIDER_OSS, uri, false);
  const auto [rootBucket, root] = requireExactObjectLocation(
      pb::ExactObjectRevisionRef::PROVIDER_OSS, warehouse_, true);
  if (bucket != route_.bucket || rootBucket != bucket ||
      (!root.empty() && !key.starts_with(std::string(root) + "/"))) invalidScope();
  return std::string(key);
}

std::string OssProviderSession::sign(const sdk::GeneratePresignedUrlRequest& request) const {
  const auto signedResult = signer_->sign(request);
  if (!signedResult || !signedResult->starts_with(origin_ + "/")) {
    throw ScopedRangeReadError(RangeStatus::SIGNING);
  }
  return *signedResult;
}

std::unique_ptr<ScopedObjectVersionReader> OssProviderSession::openVersion(
    std::string_view uri, std::string version, uint64_t size) const {
  if (!boundedExactObjectField(version, 1024) || version == "null" || version.find(' ') != version.npos) invalidScope();
  return std::make_unique<OssScopedVersionReader>(requireObjectKey(uri), std::move(version), size, shared_from_this());
}

std::unique_ptr<ScopedObjectVersionReader> OssProviderSession::openVersion(
    std::string_view uri, std::string version, uint64_t size, const OssEncryptionPolicy& encryption) const {
  if (!boundedExactObjectField(version, 1024) || version == "null" || version.find(' ') != version.npos) invalidScope();
  return std::make_unique<OssScopedVersionReader>(
      requireObjectKey(uri), std::move(version), size, shared_from_this(), encryption);
}

std::shared_ptr<const OssProviderSession> openScopedOssProviderSession(
    const pb::ObjectStoreExecutionBinding& storage, const std::string& workerCaBundle) {
  if (!storage.has_oss() || storage.has_s3() || !storage.has_catalog() || storage.tenant_id().empty()) invalidScope();
  const auto [bucket, prefix] = requireExactObjectLocation(
      pb::ExactObjectRevisionRef::PROVIDER_OSS, storage.warehouse_uri(), true);
  (void)prefix;
  const auto& settings = storage.oss();
  ExactObjectRoute route{std::string(bucket), settings.endpoint(), settings.region(),
      settings.path_style_access() ? ObjectAddressingMode::PathStyle : ObjectAddressingMode::VirtualHosted,
      settings.tls_enabled()};
  using Mode = pb::OssExecutionSettings;
  switch (settings.addressing_mode()) {
    case Mode::ADDRESSING_MODE_UNSPECIFIED: break;
    case Mode::ADDRESSING_MODE_VIRTUAL_HOSTED:
      if (settings.path_style_access()) invalidScope();
      break;
    case Mode::ADDRESSING_MODE_PATH_STYLE:
      if (!settings.path_style_access()) invalidScope();
      break;
    case Mode::ADDRESSING_MODE_CNAME:
      if (settings.path_style_access() || !route.tls) invalidScope();
      route.addressing = ObjectAddressingMode::Cname;
      break;
    default: invalidScope();
  }
  return std::make_shared<OssProviderSession>(std::move(route), storage, workerCaBundle);
}

std::unique_ptr<OssSdkMultipartClient> openScopedOssMultipartClient(
    const pb::ObjectStoreExecutionBinding& storage, std::string_view uri, const std::string& workerCaBundle) {
  // Reuse the existing canonical provider scope and explicit Worker trust,
  // without changing the ordinary single-PUT or reader admission.
  auto session = openScopedOssProviderSession(storage, workerCaBundle);
  auto key = session->requireObjectKey(uri);
  const auto& route = session->route_;
  const auto& settings = storage.oss();
  OssSdkMultipartClient::Settings configuration{route.endpoint, route.region, settings.access_key(),
      settings.secret_key(), settings.security_token(), session->workerCaBundle_, route.pathStyle(), route.cname()};
  return std::make_unique<OssSdkMultipartClient>(std::move(configuration), route.bucket, std::move(key), std::string(uri));
}

std::string OssProviderSession::putVersioned(std::string_view uri, OssVersionedPutBody& body) const {
  return putVersionedImpl(uri, body, nullptr);
}

std::string OssProviderSession::putVersioned(
    std::string_view uri, OssVersionedPutBody& body, const OssEncryptionPolicy& encryption) const {
  return putVersionedImpl(uri, body, &encryption);
}

std::string OssProviderSession::putVersionedImpl(
    std::string_view uri, OssVersionedPutBody& body, const OssEncryptionPolicy* encryption) const {
  if (body.started()) throw std::invalid_argument("Scoped OSS artifact PUT body already consumed");
  const auto size = body.size();
  const auto objectKey = requireObjectKey(uri);
  const auto& contentMd5 = body.contentMd5();

  // Versioned OSS writes acknowledge a new immutable provider generation.
  // Unlike S3 conditional create, forbid-overwrite is not effective on a
  // versioned OSS bucket. Durable original-attempt custody remains upstream.
  sdk::GeneratePresignedUrlRequest request(bucket(), objectKey, sdk::Http::Put);
  request.setExpires(std::time(nullptr) + 30);
  request.HttpMetaData()["content-md5"] = contentMd5;
  request.HttpMetaData()["content-type"] = "application/octet-stream";
  if (encryption) {
    request.HttpMetaData()["x-oss-server-side-encryption"] = encryption->algorithm();
    if (!encryption->kmsKeyId().empty()) {
      request.HttpMetaData()["x-oss-server-side-encryption-key-id"] = encryption->kmsKeyId();
    }
  }
  const auto signedUrl = sign(request);

  // Execute the PUT via libcurl.
  OssPutReceipt transfer;
  using Curl = std::unique_ptr<CURL, decltype(&curl_easy_cleanup)>;
  using Headers = std::unique_ptr<curl_slist, decltype(&curl_slist_free_all)>;
  Curl curl(curl_easy_init(), curl_easy_cleanup);
  if (!curl) throw std::runtime_error("Cannot initialize OSS artifact PUT transport");

  std::string lengthStr = std::to_string(size);
  Headers headers(curl_slist_append(nullptr, ("Content-Length: " + lengthStr).c_str()), curl_slist_free_all);
  if (!headers) throw std::bad_alloc();
  auto* extended = curl_slist_append(headers.get(), ("Content-MD5: " + contentMd5).c_str());
  if (!extended) throw std::bad_alloc();
  (void)headers.release();
  headers.reset(extended);
  extended = curl_slist_append(headers.get(), "Content-Type: application/octet-stream");
  if (!extended) throw std::bad_alloc();
  (void)headers.release();
  headers.reset(extended);
  extended = curl_slist_append(headers.get(), "Accept-Encoding: identity");
  if (!extended) throw std::bad_alloc();
  (void)headers.release();
  headers.reset(extended);

  if (encryption) {
    auto append = [&](const std::string& header) {
      auto* next = curl_slist_append(headers.get(), header.c_str());
      if (!next) throw std::bad_alloc();
      (void)headers.release();
      headers.reset(next);
    };
    append("x-oss-server-side-encryption: " + encryption->algorithm());
    if (!encryption->kmsKeyId().empty()) {
      append("x-oss-server-side-encryption-key-id: " + encryption->kmsKeyId());
    }
  }
  extended = curl_slist_append(headers.get(), "Expect:");
  if (!extended) throw std::bad_alloc();
  (void)headers.release();
  headers.reset(extended);

  auto opt = [&](CURLoption option, auto value) {
    if (curl_easy_setopt(curl.get(), option, value) != CURLE_OK) {
      throw std::runtime_error("OSS artifact PUT option failed");
    }
  };
  opt(CURLOPT_URL, signedUrl.c_str());
  opt(CURLOPT_PROTOCOLS_STR, "https");
  opt(CURLOPT_PROXY, "");
  opt(CURLOPT_NETRC, static_cast<long>(CURL_NETRC_IGNORED));
  opt(CURLOPT_FOLLOWLOCATION, 0L);
  opt(CURLOPT_SSL_VERIFYPEER, 1L);
  opt(CURLOPT_SSL_VERIFYHOST, 2L);
  opt(CURLOPT_SSLVERSION, static_cast<long>(CURL_SSLVERSION_TLSv1_2));
  if (!workerCaBundle_.empty()) opt(CURLOPT_CAINFO, workerCaBundle_.c_str());
  opt(CURLOPT_NOSIGNAL, 1L);
  opt(CURLOPT_HTTP_VERSION, static_cast<long>(CURL_HTTP_VERSION_1_1));
  opt(CURLOPT_FRESH_CONNECT, 1L);
  opt(CURLOPT_FORBID_REUSE, 1L);
  opt(CURLOPT_HTTP_CONTENT_DECODING, 0L);
  opt(CURLOPT_CUSTOMREQUEST, "PUT");
  opt(CURLOPT_UPLOAD, 1L);
  opt(CURLOPT_UPLOAD_BUFFERSIZE, static_cast<long>(OssVersionedPutBody::kWindowBytes));
  opt(CURLOPT_INFILESIZE_LARGE, static_cast<curl_off_t>(size));

  struct ReadCtx {
    OssVersionedPutBody& body;
    std::exception_ptr failure;
  } readCtx{body, {}};
  opt(CURLOPT_READDATA, &readCtx);
  opt(CURLOPT_READFUNCTION, +[](char* buffer, size_t size, size_t nmemb, void* ctx) noexcept -> size_t {
    auto& r = *static_cast<ReadCtx*>(ctx);
    if (size != 1 || r.failure) return CURL_READFUNC_ABORT;
    try {
      return r.body.read({buffer, nmemb});
    } catch (...) {
      r.failure = std::current_exception();
      return CURL_READFUNC_ABORT;
    }
  });

  opt(CURLOPT_HTTPHEADER, headers.get());
  opt(CURLOPT_HEADERFUNCTION, +[](char* data, size_t size, size_t count, void* ctx) noexcept -> size_t {
    if (size != 1) return 0;
    return static_cast<OssPutReceipt*>(ctx)->observe({data, count}) ? count : 0;
  });
  opt(CURLOPT_HEADERDATA, &transfer);
  // A successful PutObject has no response body. Do not silently consume
  // unbounded provider payloads on this small control response.
  opt(CURLOPT_WRITEFUNCTION, +[](char*, size_t, size_t, void*) noexcept -> size_t { return 0; });
  opt(CURLOPT_CONNECTTIMEOUT_MS, 10000L);
  opt(CURLOPT_TIMEOUT_MS, 60000L);

  const auto result = curl_easy_perform(curl.get());
  if (readCtx.failure) std::rethrow_exception(readCtx.failure);
  if (result != CURLE_OK) {
    throw std::runtime_error("OSS artifact PUT transport failed");
  }
  long httpCode = 0;
  curl_easy_getinfo(curl.get(), CURLINFO_RESPONSE_CODE, &httpCode);
  const auto version = transfer.version();
  if (httpCode != 200 || !transfer.admitted() || !body.complete()
      || !boundedExactObjectField(version, 1024)) {
    throw std::runtime_error("OSS artifact PUT lacks an authoritative version");
  }
  return version;
}

std::unique_ptr<ScopedObjectVersionReader> openPrivateOssSourceReader(
    const pb::DataSplit& split, const pb::ObjectStoreExecutionBinding& storage,
    const std::string& tenant, const std::string& workerCaBundle) {
  return openPrivateOssSourceReader(pangrova::split::requireExactSourceIdentity(split), storage, tenant,
      workerCaBundle);
}
std::unique_ptr<ScopedObjectVersionReader> openPrivateOssSourceReader(
    const split::ExactSourceIdentity& source, const pb::ObjectStoreExecutionBinding& storage,
    const std::string& tenant, const std::string& workerCaBundle) {
  if (source.provider != pb::ExactObjectRevisionRef::PROVIDER_OSS) invalidScope();
  auto route = pangrova::split::requireExactSourceStorageRoute(source, storage, tenant);
  return openOssReader(source.object_key, source.provider_version, source.size,
      std::move(route), storage, workerCaBundle);
}

ScopedVersionReadLease openPrivateOssRetainedObjectReader(const pb::ExactObjectRevisionRef& original,
    std::string_view uri, const pb::CatalogExecutionBinding& catalog, std::string_view root,
    ExactObjectRouteProfile profile, const pb::ObjectStoreExecutionBinding& storage,
    const std::string& tenant, std::shared_ptr<StorageReadLease> lease,
    uint64_t taskDeadlineEpochMs, StorageReadLease::Deadline until,
    const std::string& workerCaBundle) {
  if (original.provider() != pb::ExactObjectRevisionRef::PROVIDER_OSS) invalidScope();
  auto route = requireRetainedExactObjectRoute(original, uri, catalog, root, profile, storage, tenant);
  return ScopedVersionReadLease::openRetained(original, std::move(lease), taskDeadlineEpochMs, until,
      [&](const auto& receipt) {
        return openOssReader(receipt.object_key(), receipt.version_id(), receipt.size_bytes(),
            std::move(route), storage, workerCaBundle);
      });
}

void readPrivateOssArtifact(const pb::ArtifactObject& object,
    const pb::CatalogExecutionBinding& catalog, std::string_view generationRoot,
    const pb::ObjectStoreExecutionBinding& storage,
    const std::string& tenant, const std::shared_ptr<StorageReadLease>& lease,
    uint64_t taskDeadlineEpochMs, StorageReadLease::Deadline until,
    std::span<char> scratch, const std::function<void(std::string_view)>& consume,
    const std::string& workerCaBundle) {
  constexpr uint64_t kMaximumVersionedArtifactBytes = 64ULL * 1024 * 1024;
  const auto& original = object.exact_revision();
  const auto& checksum = object.checksum();
  if (!object.has_exact_revision() || !object.has_checksum()
      || !object.GetReflection()->GetUnknownFields(object).empty()
      || !checksum.GetReflection()->GetUnknownFields(checksum).empty()
      || checksum.algorithm() != pb::Checksum::ALGORITHM_SHA256 || checksum.digest().size() != 32
      || !object.s3_version_id().empty() || !object.encryption_key_ref().empty()
      || !validExactObjectRevisionEnvelope(original) || original.provider() != pb::ExactObjectRevisionRef::PROVIDER_OSS
      || original.size_bytes() == 0 || original.size_bytes() > kMaximumVersionedArtifactBytes
      || object.size_bytes() != original.size_bytes()
      || !lease || !taskDeadlineEpochMs || scratch.empty() || scratch.size() > kExactReadRangeBytes || !consume) {
    invalidScope();
  }
  auto reader = openPrivateOssRetainedObjectReader(original, object.opaque_uri(), catalog, generationRoot,
      ExactObjectRouteProfile::ArtifactGeneration, storage, tenant, lease, taskDeadlineEpochMs, until, workerCaBundle);
  copyExactFileRanges({checksum.digest(), original.size_bytes()}, scratch,
      [&](uint64_t offset, std::span<char> window) -> std::string_view {
        const auto status = reader.readAt(offset,
            {reinterpret_cast<uint8_t*>(window.data()), window.size()}, until);
        if (status != RangeStatus::OK) throw ScopedRangeReadError(status);
        return {window.data(), window.size()};
      }, consume, [&] { reader.requireActive(until); });
}

}  // namespace pangrova::resource
