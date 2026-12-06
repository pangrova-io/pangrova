#include "engine/resource/oss/OssScopedArtifactStorage.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/FileContentIdentity.h"

#include <alibabacloud/oss/OssClient.h>
#include <alibabacloud/oss/http/HttpClient.h>
#include <curl/curl.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <cstring>
#include <ctime>
#include <mutex>
#include <stdexcept>
#include <utility>

#include <openssl/evp.h>

#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::resource {
namespace {
namespace sdk = AlibabaCloud::OSS;
namespace pb = protocol::v2;
constexpr size_t kHeaderLimit = 16 * 1024;
constexpr uint64_t kMaximumVersionedPutBytes = 64ULL * 1024 * 1024;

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

// Extract bucket and object key from an oss:// URI.
std::pair<std::string, std::string> parseOssUri(const std::string& uri) {
  if (!uri.starts_with("oss://") || uri.size() <= 6) {
    throw std::invalid_argument("Invalid OSS artifact URI scheme");
  }
  const auto path = uri.substr(6);
  const auto separator = path.find('/');
  if (separator == std::string_view::npos || separator == 0) {
    throw std::invalid_argument("Missing OSS bucket or object key");
  }
  const auto bucket = path.substr(0, separator);
  const auto key = path.substr(separator + 1);
  if (!label(bucket) || key.empty()) {
    throw std::invalid_argument("Invalid OSS bucket label or empty object key");
  }
  return {std::string(bucket), std::string(key)};
}

std::string exactOrigin(std::string_view endpoint, std::string_view bucket,
    bool pathStyle, bool cname) {
  if (!clean(endpoint, 4096) || !endpoint.starts_with("https://")) {
    throw std::invalid_argument("Invalid OSS endpoint for artifact storage");
  }
  auto host_port = endpoint.substr(8);
  if (host_port.ends_with('/')) {
    if (cname) throw std::invalid_argument("CNAME route cannot have trailing slash");
    host_port.remove_suffix(1);
  }
  const auto separator = host_port.find(':');
  const auto host = host_port.substr(0, separator);
  if (host.size() > 253 || !hostLabels(host) || (cname && host.find('.') == host.npos)) {
    throw std::invalid_argument("Invalid OSS endpoint host labels");
  }
  if (separator != std::string_view::npos) {
    const auto port = host_port.substr(separator + 1);
    unsigned number = 0;
    const auto [end, error] = std::from_chars(port.data(), port.data() + port.size(), number);
    if (error != std::errc{} || end != port.data() + port.size() || !number || number > 65535) {
      throw std::invalid_argument("Invalid OSS endpoint port");
    }
  }
  const std::string bare = "https://" + std::string(host_port);
  std::unique_ptr<CURLU, decltype(&curl_url_cleanup)> parsed(curl_url(), curl_url_cleanup);
  char* value = nullptr;
  if (!parsed || curl_url_set(parsed.get(), CURLUPART_URL, bare.c_str(), 0) != CURLUE_OK
      || curl_url_get(parsed.get(), CURLUPART_HOST, &value, 0) != CURLUE_OK) {
    throw std::invalid_argument("Cannot normalize OSS endpoint origin");
  }
  std::unique_ptr<char, decltype(&curl_free)> normalized(value, curl_free);
  if (host != normalized.get() || (!pathStyle && !cname && host.find_first_not_of("0123456789.") == host.npos)) {
    throw std::invalid_argument("OSS endpoint host mismatch after normalization");
  }
  return pathStyle || cname ? bare
      : "https://" + std::string(bucket) + "." + std::string(host_port);
}

// The upstream C++ SDK may only sign. No SDK retry, ambient metadata
// fetch, or private HTTP path can issue a second backend call.
class LocalSigningOnly final : public sdk::HttpClient {
 public:
  std::shared_ptr<sdk::HttpResponse> makeRequest(const std::shared_ptr<sdk::HttpRequest>&) override {
    throw std::logic_error("Private OSS artifact signer cannot perform transport I/O");
  }
};

// InitializeSdk/ShutdownSdk mutate an unprotected SDK-global flag and each
// acquire/release one libcurl global reference. Serialize both transitions.
class OssSdkLease final {
 public:
  OssSdkLease() {
    auto& state = shared();
    std::lock_guard lock(state.mutex);
    if (state.readers == 0) {
      if (sdk::IsSdkInitialized()) throw std::logic_error("OSS SDK already has an external owner");
      sdk::InitializeSdk();
      const auto* curl = curl_version_info(CURLVERSION_NOW);
      constexpr int required = CURL_VERSION_SSL | CURL_VERSION_ASYNCHDNS | CURL_VERSION_THREADSAFE;
      if (!curl || (curl->features & required) != required) {
        sdk::ShutdownSdk();
        throw std::runtime_error("Native OSS artifact storage requires TLS, asynchronous DNS and thread-safe libcurl initialization");
      }
      sdk::SetLogLevel(sdk::LogLevel::LogOff);
      sdk::SetLogCallback(nullptr);
    }
    ++state.readers;
  }

  OssSdkLease(const OssSdkLease&) = delete;
  OssSdkLease& operator=(const OssSdkLease&) = delete;

  ~OssSdkLease() {
    auto& state = shared();
    std::lock_guard lock(state.mutex);
    if (--state.readers == 0) sdk::ShutdownSdk();
  }

 private:
  struct State {
    std::mutex mutex;
    size_t readers{0};
  };
  static State& shared() {
    static State state;
    return state;
  }
};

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

// PUT response captures the version ID assigned by the provider.
struct PutTransfer {
  std::string versionId;
  size_t headerBytes = 0;
  bool status = false;
  bool admitted = false;
};

size_t putResponseHeader(char* data, size_t size, size_t count, void* context) noexcept {
  auto& transfer = *static_cast<PutTransfer*>(context);
  if (size != 1 || count > kHeaderLimit - transfer.headerBytes) return 0;
  transfer.headerBytes += count;
  const auto header = trim({data, count});
  if (header.starts_with("HTTP/")) {
    const auto separator = header.find(' ');
    if (transfer.status || separator == header.npos) return 0;
    const auto code = trim(header.substr(separator + 1));
    const auto status = code.substr(0, code.find(' '));
    if (status != "200") return 0;
    transfer.status = true;
    return count;
  }
  if (!transfer.status) return 0;
  if (header.empty()) {
    transfer.admitted = !transfer.versionId.empty();
    return transfer.admitted ? count : 0;
  }
  const auto separator = header.find(':');
  if (separator == header.npos || separator == 0 || data[0] == ' ' || data[0] == '\t') return 0;
  const auto name = header.substr(0, separator);
  const auto value = trim(header.substr(separator + 1));
  if (equalHeader(name, "x-oss-version-id")) {
    if (value.empty() || value.size() > 1024 || value == "null") return 0;
    transfer.versionId = std::string(value);
  }
  return count;
}

// Range read response handling.
struct RangeTransfer {
  std::span<char> destination;
  std::string length, range, version;
  size_t headerBytes = 0, used = 0;
  bool status = false, admitted = false;
  int failure = 0;
  unsigned matched = 0;
};

size_t rangeResponseHeader(char* data, size_t size, size_t count, void* context) noexcept {
  auto& transfer = *static_cast<RangeTransfer*>(context);
  transfer.failure = 1;
  if (size != 1 || count > kHeaderLimit - transfer.headerBytes) return 0;
  transfer.headerBytes += count;
  const auto header = trim({data, count});
  if (header.starts_with("HTTP/")) {
    const auto separator = header.find(' ');
    if (transfer.status || separator == header.npos) return 0;
    const auto code = trim(header.substr(separator + 1));
    const auto status = code.substr(0, code.find(' '));
    if (status == "401" || status == "403") {
      transfer.failure = 2;
      return 0;
    }
    if (status != "206") return 0;
    transfer.status = true;
    return count;
  }
  if (!transfer.status || transfer.admitted) return 0;
  if (header.empty()) {
    const unsigned required = 7U;  // length + range + version.
    transfer.admitted = (transfer.matched & required) == required;
    if (transfer.admitted) transfer.failure = 0;
    return transfer.admitted ? count : 0;
  }
  const auto separator = header.find(':');
  if (separator == header.npos || separator == 0 || data[0] == ' ' || data[0] == '\t') return 0;
  const auto name = header.substr(0, separator);
  const auto value = trim(header.substr(separator + 1));
  unsigned bit = 0;
  if (equalHeader(name, "content-length")) {
    if (value != transfer.length) return 0;
    bit = 1;
  } else if (equalHeader(name, "content-range")) {
    if (value != transfer.range) return 0;
    bit = 2;
  } else if (equalHeader(name, "x-oss-version-id")) {
    if (value != transfer.version) return 0;
    bit = 4;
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

size_t rangeResponseBody(char* data, size_t size, size_t count, void* context) noexcept {
  auto& transfer = *static_cast<RangeTransfer*>(context);
  if (!transfer.status || !transfer.admitted || size != 1
      || count > transfer.destination.size() - transfer.used) return 0;
  std::memcpy(transfer.destination.data() + transfer.used, data, count);
  transfer.used += count;
  return count;
}

// Connection settings parsed from the binding; bucket/key come from each URI.
struct OssConnectionSettings {
  std::string endpoint;
  std::string region;
  std::string accessKey;
  std::string secretKey;
  std::string securityToken;
  bool pathStyle = false;
  bool cname = false;
  bool tls = true;
};

OssConnectionSettings parseConnectionSettings(const std::string& binding) {
  pb::ObjectStoreExecutionBinding parsed;
  if (!parsed.ParseFromString(binding) || !parsed.has_oss()) {
    throw std::invalid_argument("Invalid OSS artifact storage binding");
  }
  const auto& settings = parsed.oss();
  if (!clean(settings.access_key(), 4096) || !clean(settings.secret_key(), 4096)
      || !clean(settings.endpoint(), 4096) || !clean(settings.region(), 4096)
      || !settings.endpoint().starts_with("https://")
      || (!settings.security_token().empty() && !clean(settings.security_token(), 4096))) {
    throw std::invalid_argument("Incomplete OSS artifact storage authority");
  }
  OssConnectionSettings result;
  result.endpoint = settings.endpoint();
  result.region = settings.region();
  result.accessKey = settings.access_key();
  result.secretKey = settings.secret_key();
  result.securityToken = settings.security_token();
  result.pathStyle = settings.path_style_access();
  result.tls = settings.tls_enabled();
  using Mode = pb::OssExecutionSettings;
  switch (settings.addressing_mode()) {
    case Mode::ADDRESSING_MODE_UNSPECIFIED: break;
    case Mode::ADDRESSING_MODE_VIRTUAL_HOSTED:
      if (settings.path_style_access()) throw std::invalid_argument("Conflicting OSS addressing mode");
      break;
    case Mode::ADDRESSING_MODE_PATH_STYLE:
      if (!settings.path_style_access()) throw std::invalid_argument("Conflicting OSS addressing mode");
      break;
    case Mode::ADDRESSING_MODE_CNAME:
      if (settings.path_style_access() || !result.tls) throw std::invalid_argument("Conflicting OSS CNAME route");
      result.cname = true;
      break;
    default: throw std::invalid_argument("Unknown OSS addressing mode");
  }
  return result;
}

class OssScopedArtifactStorage final : public ScopedArtifactStorage {
 public:
  explicit OssScopedArtifactStorage(const std::string& binding)
      : settings_(parseConnectionSettings(binding)) {
    sdk::ClientConfiguration config;
    config.scheme = sdk::Http::HTTPS;
    config.isPathStyle = settings_.pathStyle;
    config.isCname = settings_.cname;
    config.signatureVersion = sdk::SignatureVersionType::V4;
    config.httpClient = std::make_shared<LocalSigningOnly>();
    signer_ = std::make_unique<sdk::OssClient>(settings_.endpoint, settings_.accessKey,
        settings_.secretKey, settings_.securityToken, config);
    signer_->SetRegion(settings_.region);
  }

  ArtifactObjectProvider provider() const noexcept override { return ArtifactObjectProvider::OSS; }

  void readVersionRange(const ArtifactObjectRevision& object,
      uint64_t offset, uint64_t count, char* destination) override;

 private:
  ArtifactObjectRevision putPreparedVersion(std::istream& source, const ArtifactObjectDraft& draft,
      facebook::velox::memory::MemoryPool* pool) override;

  std::string signUrl(const std::string& bucket, const std::string& objectKey,
      const std::string& version, sdk::Http::Method method, int expiresSeconds) const;

  const OssConnectionSettings settings_;
  OssSdkLease sdkLease_;
  mutable std::mutex signing_;
  std::unique_ptr<sdk::OssClient> signer_;
};

std::string OssScopedArtifactStorage::signUrl(const std::string& bucket,
    const std::string& objectKey, const std::string& version,
    sdk::Http::Method method, int expiresSeconds) const {
  const auto origin = exactOrigin(settings_.endpoint, bucket, settings_.pathStyle, settings_.cname);
  sdk::GeneratePresignedUrlRequest request(bucket, objectKey, method);
  if (!version.empty()) request.setVersionId(version);
  request.setExpires(std::time(nullptr) + expiresSeconds);
  std::string signedUrl;
  {
    std::lock_guard lock(signing_);
    const auto result = signer_->GeneratePresignedUrl(request);
    if (!result.isSuccess() || !result.result().starts_with(origin + "/")) {
      throw std::runtime_error("OSS artifact signing failed or origin mismatch");
    }
    signedUrl = result.result();
  }
  return signedUrl;
}

ArtifactObjectRevision OssScopedArtifactStorage::putPreparedVersion(
    std::istream& source, const ArtifactObjectDraft& draft,
    facebook::velox::memory::MemoryPool* pool) {
  const auto& uri = draft.uri();
  const auto& sha256 = draft.content().sha256;
  const auto size = draft.content().size;
  if (!pool || size == 0 || size > kMaximumVersionedPutBytes || sha256.size() != 32) {
    throw std::runtime_error("Scoped OSS artifact PUT exceeds bounded Native payload");
  }
  const auto [bucket, objectKey] = parseOssUri(uri);

  // Allocate from the Velox pool and read the full payload.
  auto* data = pool->allocate(static_cast<int64_t>(size));
  struct PoolGuard {
    facebook::velox::memory::MemoryPool* pool;
    void* data;
    int64_t bytes;
    ~PoolGuard() { if (data) pool->free(data, bytes); }
  } guard{pool, data, static_cast<int64_t>(size)};
  readExactFileBytes(source, {static_cast<char*>(data), static_cast<size_t>(size)});

  // Compute Content-MD5 for the PUT (base64 of MD5 digest).
  std::array<unsigned char, EVP_MAX_MD_SIZE> md5digest{};
  unsigned int md5len = 0;
  if (EVP_Digest(data, static_cast<size_t>(size), md5digest.data(), &md5len, EVP_md5(), nullptr) != 1) {
    throw std::runtime_error("Cannot compute OSS artifact Content-MD5");
  }
  static constexpr char kBase64[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  std::string contentMd5;
  contentMd5.reserve(((md5len + 2) / 3) * 4);
  for (unsigned int i = 0; i < md5len; i += 3) {
    const unsigned b = (static_cast<unsigned>(md5digest[i]) << 16)
        | (i + 1 < md5len ? static_cast<unsigned>(md5digest[i + 1]) << 8 : 0)
        | (i + 2 < md5len ? static_cast<unsigned>(md5digest[i + 2]) : 0);
    contentMd5.push_back(kBase64[(b >> 18) & 0x3f]);
    contentMd5.push_back(kBase64[(b >> 12) & 0x3f]);
    contentMd5.push_back(i + 1 < md5len ? kBase64[(b >> 6) & 0x3f] : '=');
    contentMd5.push_back(i + 2 < md5len ? kBase64[b & 0x3f] : '=');
  }

  const auto signedUrl = signUrl(bucket, objectKey, {}, sdk::Http::Put, 300);

  // Execute the PUT via libcurl.
  PutTransfer transfer;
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
  opt(CURLOPT_NOSIGNAL, 1L);
  opt(CURLOPT_HTTP_VERSION, static_cast<long>(CURL_HTTP_VERSION_1_1));
  opt(CURLOPT_FRESH_CONNECT, 1L);
  opt(CURLOPT_FORBID_REUSE, 1L);
  opt(CURLOPT_HTTP_CONTENT_DECODING, 0L);
  opt(CURLOPT_CUSTOMREQUEST, "PUT");
  opt(CURLOPT_UPLOAD, 1L);
  opt(CURLOPT_INFILESIZE_LARGE, static_cast<curl_off_t>(size));

  struct ReadCtx {
    const char* data;
    size_t remaining;
  } readCtx{static_cast<const char*>(data), static_cast<size_t>(size)};
  opt(CURLOPT_READDATA, &readCtx);
  opt(CURLOPT_READFUNCTION, +[](char* buffer, size_t, size_t nmemb, void* ctx) -> size_t {
    auto& r = *static_cast<ReadCtx*>(ctx);
    const auto available = std::min(nmemb, r.remaining);
    if (available == 0) return 0;
    std::memcpy(buffer, r.data, available);
    r.data += available;
    r.remaining -= available;
    return available;
  });

  opt(CURLOPT_HTTPHEADER, headers.get());
  opt(CURLOPT_HEADERFUNCTION, putResponseHeader);
  opt(CURLOPT_HEADERDATA, &transfer);
  opt(CURLOPT_WRITEFUNCTION, +[](char*, size_t, size_t count, void*) -> size_t { return count; });
  opt(CURLOPT_CONNECTTIMEOUT_MS, 10000L);
  opt(CURLOPT_TIMEOUT_MS, 60000L);

  const auto result = curl_easy_perform(curl.get());
  if (result != CURLE_OK) {
    throw std::runtime_error("OSS artifact PUT transport failed");
  }
  long httpCode = 0;
  curl_easy_getinfo(curl.get(), CURLINFO_RESPONSE_CODE, &httpCode);
  if (httpCode != 200 || !transfer.status || !transfer.admitted || transfer.versionId.empty()) {
    throw std::runtime_error("OSS artifact PUT lacks an authoritative version");
  }
  return ArtifactObjectRevision(provider(), uri, transfer.versionId, size, sha256);
}

void OssScopedArtifactStorage::readVersionRange(const ArtifactObjectRevision& object,
    uint64_t offset, uint64_t count, char* destination) {
  const auto object_size = object.size();
  if (object.provider() != provider() || !destination || count == 0 || count > kExactReadRangeBytes ||
      offset > object_size || count > object_size - offset) {
    throw std::runtime_error("Invalid OSS artifact version range");
  }
  const auto [bucket, objectKey] = parseOssUri(object.uri());
  const auto interval = std::to_string(offset) + "-" + std::to_string(offset + count - 1);
  const auto signedUrl = signUrl(bucket, objectKey, object.version(), sdk::Http::Get, 300);

  RangeTransfer transfer;
  transfer.destination = std::span<char>(destination, static_cast<size_t>(count));
  transfer.length = std::to_string(count);
  transfer.range = "bytes " + interval + "/" + std::to_string(object_size);
  transfer.version = object.version();

  using Curl = std::unique_ptr<CURL, decltype(&curl_easy_cleanup)>;
  using Headers = std::unique_ptr<curl_slist, decltype(&curl_slist_free_all)>;
  Curl curl(curl_easy_init(), curl_easy_cleanup);
  if (!curl) throw std::runtime_error("Cannot initialize OSS artifact range read transport");
  Headers headers(curl_slist_append(nullptr, "x-oss-range-behavior: standard"), curl_slist_free_all);
  if (!headers) throw std::bad_alloc();
  auto* extended = curl_slist_append(headers.get(), "Accept-Encoding: identity");
  if (!extended) throw std::bad_alloc();
  (void)headers.release();
  headers.reset(extended);

  auto opt = [&](CURLoption option, auto value) {
    if (curl_easy_setopt(curl.get(), option, value) != CURLE_OK) {
      throw std::runtime_error("OSS artifact range read option failed");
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
  opt(CURLOPT_NOSIGNAL, 1L);
  opt(CURLOPT_HTTP_VERSION, static_cast<long>(CURL_HTTP_VERSION_1_1));
  opt(CURLOPT_FRESH_CONNECT, 1L);
  opt(CURLOPT_FORBID_REUSE, 1L);
  opt(CURLOPT_HTTP_CONTENT_DECODING, 0L);
  opt(CURLOPT_RANGE, interval.c_str());
  opt(CURLOPT_MAXFILESIZE_LARGE, static_cast<curl_off_t>(count));
  opt(CURLOPT_HTTPHEADER, headers.get());
  opt(CURLOPT_HEADERFUNCTION, rangeResponseHeader);
  opt(CURLOPT_HEADERDATA, &transfer);
  opt(CURLOPT_WRITEFUNCTION, rangeResponseBody);
  opt(CURLOPT_WRITEDATA, &transfer);
  opt(CURLOPT_CONNECTTIMEOUT_MS, 5000L);
  opt(CURLOPT_TIMEOUT_MS, 30000L);

  const auto result = curl_easy_perform(curl.get());
  if (result != CURLE_OK || !transfer.status || !transfer.admitted || transfer.used != count) {
    if (transfer.used) std::fill_n(destination, transfer.used, char{0});
    if (transfer.failure == 2) throw std::runtime_error("OSS artifact range read authorization failed");
    throw std::runtime_error("OSS artifact version range is unconfirmed");
  }
}

}  // namespace

std::unique_ptr<ScopedArtifactStorage> openScopedOssArtifactStorage(const std::string& binding) {
  return std::make_unique<OssScopedArtifactStorage>(binding);
}

}  // namespace pangrova::resource
