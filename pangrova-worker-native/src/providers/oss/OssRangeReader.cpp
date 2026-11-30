#include "providers/oss/OssRangeReader.h"

#include <alibabacloud/oss/OssClient.h>
#include <alibabacloud/oss/http/HttpClient.h>
#include <curl/curl.h>

#include <charconv>
#include <cstring>
#include <ctime>
#include <string_view>

#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::resource {
namespace {
namespace oss = AlibabaCloud::OSS;
namespace pb = protocol::v2;
using Clock = StorageReadLease::Clock;
constexpr size_t kLimit = 8 * 1024 * 1024, kHeaderLimit = 16 * 1024;
[[noreturn]] void invalidScope() {
  throw std::invalid_argument("Invalid native OSS storage authority or immutable receipt");
}
bool clean(std::string_view s, size_t max) {
  return !s.empty() && s.size() <= max &&
         std::none_of(s.begin(), s.end(), [](unsigned char c) { return c < 32 || c == 127; });
}
bool label(std::string_view s) {
  return !s.empty() && s.size() <= 63 && s.front() != '-' && s.back() != '-' &&
         std::all_of(s.begin(), s.end(),
                     [](char c) { return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-'; });
}
template <class F>
bool allParts(std::string_view s, char sep, F valid) {
  for (;;) {
    auto i = s.find(sep);
    if (!valid(s.substr(0, i))) return false;
    if (i == s.npos) return true;
    s.remove_prefix(i + 1);
  }
}
bool keyPath(std::string_view key) {
  return clean(key, 1023) && key.find_first_of("\\%") == key.npos &&
         allParts(key, '/', [](auto p) { return !p.empty() && p != "." && p != ".."; });
}
std::string warehousePrefix(std::string_view raw) {
  if (raw.empty()) return {};
  std::string key;
  for (size_t n = 0; n < raw.size(); ++n) {
    char c = raw[n];
    if (c == '?' || c == '#') invalidScope();
    if (c == '%') {
      if (n + 2 >= raw.size()) invalidScope();
      unsigned i{};
      const auto* start = raw.data() + n + 1;
      auto [end, ec] = std::from_chars(start, start + 2, i, 16);
      if (ec != std::errc{} || end != start + 2 || i == '/') invalidScope();
      c = static_cast<char>(i);
      n += 2;
    }
    key += c;
  }
  if (!keyPath(key)) invalidScope();
  return key + '/';
}
// Validate the immutable HTTPS origin and pin the signed URL to the same host.
// Compare libcurl's normalized host too: reject ambiguous numeric IP forms.
std::string origin(std::string_view s, std::string_view bucket, bool path_style) {
  if (!clean(s, 4096) || !s.starts_with("https://")) invalidScope();
  s.remove_prefix(8);
  if (s.ends_with('/')) s.remove_suffix(1);
  auto colon = s.find(':');
  auto host = s.substr(0, colon);
  if (host.size() > 253 || !allParts(host, '.', label)) invalidScope();
  if (colon != s.npos) {
    auto port = s.substr(colon + 1);
    unsigned p{};
    auto [end, ec] = std::from_chars(port.data(), port.data() + port.size(), p);
    if (ec != std::errc{} || end != port.data() + port.size() || !p || p > 65535) invalidScope();
  }
  std::string bare = "https://" + std::string(s);
  std::unique_ptr<CURLU, decltype(&curl_url_cleanup)> parsed(curl_url(), curl_url_cleanup);
  char* value = nullptr;
  if (!parsed || curl_url_set(parsed.get(), CURLUPART_URL, bare.c_str(), 0) != CURLUE_OK ||
      curl_url_get(parsed.get(), CURLUPART_HOST, &value, 0) != CURLUE_OK)
    invalidScope();
  std::unique_ptr<char, decltype(&curl_free)> normalized(value, curl_free);
  if (host != normalized.get() || (!path_style && host.find_first_not_of("0123456789.") == host.npos))
    invalidScope();
  return path_style ? bare : "https://" + std::string(bucket) + "." + std::string(s);
}
bool known(const google::protobuf::Message& v) { return v.GetReflection()->GetUnknownFields(v).empty(); }
// The SDK may sign, but an SDK retry, metadata lookup, or GET cannot bypass the budgeted transport.
class LocalSigningOnly final : public oss::HttpClient {
 public:
  std::shared_ptr<oss::HttpResponse> makeRequest(const std::shared_ptr<oss::HttpRequest>&) override {
    throw std::logic_error("Native OSS signer cannot perform transport I/O");
  }
};
void initSdk() {
  struct Runtime {
    Runtime() {
      oss::InitializeSdk();
      oss::SetLogLevel(oss::LogLevel::LogOff);
      oss::SetLogCallback(nullptr);
    }
    ~Runtime() { oss::ShutdownSdk(); }
  };
  static Runtime runtime;
}
bool ieq(std::string_view a, std::string_view b) {
  if (a.size() != b.size()) return false;
  for (size_t i = 0; i < a.size(); i++) {
    auto x = a[i];
    if (x >= 'A' && x <= 'Z') x = char(x + ('a' - 'A'));
    if (x != b[i]) return false;
  }
  return true;
}
std::string_view trim(std::string_view v) {
  const auto p = v.find_first_not_of(" \t\r\n");
  return p == v.npos ? std::string_view{} : v.substr(p, v.find_last_not_of(" \t\r\n") - p + 1);
}
struct Transfer {
  const StorageReadLease::Reservation& reservation;
  std::span<uint8_t> dst;
  std::string length, range, version;
  size_t headerBytes{}, used{};
  RangeStatus failure = RangeStatus::TRANSPORT;
  unsigned matched{};
  bool status{}, admitted{};
};
size_t header(char* p, size_t size, size_t n, void* ctx) noexcept {
  auto& t = *static_cast<Transfer*>(ctx);
  t.failure = RangeStatus::RESPONSE;
  if (size != 1 || n > kHeaderLimit - t.headerBytes) return 0;
  t.headerBytes += n;
  const auto h = trim({p, n});
  if (h.starts_with("HTTP/")) {
    auto k = h.find(' ');
    if (t.status || k == h.npos) return 0;
    auto code = trim(h.substr(k + 1));
    auto next = code.find(' ');
    if (code.substr(0, next) == "401" || code.substr(0, next) == "403") {
      t.failure = RangeStatus::AUTHORIZATION;
      return 0;
    }
    if (code.substr(0, next) != "206") return 0;  // every non-206 aborts before ANY response body
    t.status = true;
    return n;
  }
  if (!t.status || t.admitted) return 0;  // no unsolicited trailers
  if (h.empty()) {
    t.admitted = t.matched == 7;
    if (t.admitted) t.failure = RangeStatus::TRANSPORT;
    return t.admitted ? n : 0;
  }
  auto k = h.find(':');
  if (k == h.npos || k == 0 || p[0] == ' ' || p[0] == '\t') return 0;
  const auto name = h.substr(0, k), value = trim(h.substr(k + 1));
  unsigned bit = 0;
  if (ieq(name, "content-length")) {
    if (value != t.length) return 0;
    bit = 1;
  }
  if (ieq(name, "content-range")) {
    if (value != t.range) return 0;
    bit = 2;
  }
  if (ieq(name, "x-oss-version-id")) {
    if (value != t.version) return 0;
    bit = 4;
  }
  if (ieq(name, "transfer-encoding") || (ieq(name, "content-encoding") && !ieq(value, "identity"))) return 0;
  if (bit & t.matched) return 0;
  t.matched |= bit;
  return n;
}
size_t body(char* p, size_t size, size_t n, void* ctx) noexcept {
  auto& t = *static_cast<Transfer*>(ctx);
  if (t.reservation.status() != RangeStatus::OK) return 0;
  if (!t.admitted || size != 1 || n > t.dst.size() - t.used) return 0;
  std::memcpy(t.dst.data() + t.used, p, n);
  t.used += n;
  return n;
}
int progress(void* ctx, curl_off_t, curl_off_t, curl_off_t, curl_off_t) noexcept {
  return static_cast<Transfer*>(ctx)->reservation.status() != RangeStatus::OK;
}
}  // namespace
struct OssRangeReader::Session {
  std::string bucket, prefix, expected_origin, ca_bundle;
  std::shared_ptr<StorageReadLease> lease;
  uint64_t task_deadline_ms = 0;
  std::unique_ptr<oss::OssClient> signer;
};
OssRangeReader::OssRangeReader(const pb::TaskRequest& task, size_t split_index,
                               std::shared_ptr<StorageReadLease> lease, const std::string& ca_bundle) {
  if (!lease || !task.deadline_epoch_ms() || split_index >= static_cast<size_t>(task.splits_size()) ||
      !clean(task.security().tenant_id(), 4096) ||
      (!ca_bundle.empty() && (!clean(ca_bundle, 4096) || ca_bundle.front() != '/')))
    invalidScope();
  const auto& catalog = task.splits(static_cast<int>(split_index)).catalog();
  const auto& fp = catalog.configuration_fingerprint();
  if (!known(catalog) || !known(fp) || !clean(catalog.catalog_name(), 4096) ||
      !clean(catalog.connector_provider(), 4096) || !clean(catalog.catalog_incarnation_id(), 4096) ||
      !catalog.catalog_revision() || fp.algorithm() != pb::Checksum::ALGORITHM_SHA256 ||
      fp.digest().size() != 32)
    invalidScope();
  // Resolve exactly one immutable local authority for the admitted split and tenant.
  int selected = -1;
  for (int i = 0; i < task.worker_local_storage_bindings_size(); ++i) {
    const auto& s = task.worker_local_storage_bindings(i);
    if (s.tenant_id() != task.security().tenant_id() ||
        s.catalog().SerializeAsString() != catalog.SerializeAsString())
      continue;
    if (selected >= 0) invalidScope();
    selected = i;
  }
  if (selected < 0) invalidScope();
  const auto& storage = task.worker_local_storage_bindings(selected);
  const auto& settings = storage.oss();
  const std::string_view uri = storage.warehouse_uri();
  if (!known(storage) || !known(settings) || storage.has_s3() || !storage.has_oss() || !clean(uri, 8192) ||
      !uri.starts_with("oss://") || !settings.tls_enabled() || !label(settings.region()) ||
      !clean(settings.access_key(), 4096) || !clean(settings.secret_key(), 4096) ||
      (!settings.security_token().empty() && !clean(settings.security_token(), 4096)))
    invalidScope();
  auto tail = uri.substr(6);
  auto slash = tail.find('/');
  auto bucket = tail.substr(0, slash);
  if (bucket.size() < 3 || !label(bucket)) invalidScope();
  initSdk();
  const auto* curl = curl_version_info(CURLVERSION_NOW);
  if (!curl || !(curl->features & CURL_VERSION_SSL) || !(curl->features & CURL_VERSION_ASYNCHDNS))
    throw std::runtime_error("Native OSS requires TLS and deadline-aware asynchronous DNS");
  auto s = std::make_shared<Session>();
  s->bucket = bucket;
  s->prefix = warehousePrefix(slash == tail.npos ? std::string_view{} : tail.substr(slash + 1));
  s->expected_origin = origin(settings.endpoint(), bucket, settings.path_style_access());
  s->ca_bundle = ca_bundle;
  s->lease = std::move(lease);
  s->task_deadline_ms = task.deadline_epoch_ms();
  oss::ClientConfiguration cfg;
  cfg.scheme = oss::Http::HTTPS;
  cfg.isPathStyle = settings.path_style_access();
  cfg.signatureVersion = oss::SignatureVersionType::V4;
  cfg.httpClient = std::make_shared<LocalSigningOnly>();
  s->signer = std::make_unique<oss::OssClient>(settings.endpoint(), settings.access_key(),
                                               settings.secret_key(), settings.security_token(), cfg);
  s->signer->SetRegion(settings.region());
  session_ = std::move(s);
}
OssRangeReader::Object OssRangeReader::open(const std::string& relative, const std::string& version,
                                            uint64_t size) const {
  if (!keyPath(relative) || relative.size() + session_->prefix.size() > 1023 || !clean(version, 1024) ||
      version == "null" || version.find(' ') != version.npos)
    invalidScope();
  return Object(session_, session_->prefix + relative, version, size);
}
OssRangeReader::Object::Object(std::shared_ptr<const Session> session, std::string key, std::string version,
                               uint64_t size)
    : session_(std::move(session)), key_(std::move(key)), version_(std::move(version)), size_(size) {}
RangeStatus OssRangeReader::Object::readAt(uint64_t offset, std::span<uint8_t> dst,
                                           StorageReadLease::Deadline until) const {
  if (offset > size_ || dst.size() > kLimit || dst.size() > size_ - offset) return RangeStatus::INVALID_RANGE;
  // Convert remaining task time once per read, but cap before narrowing and
  // adding it to a steady-clock time point. It cannot exceed the task deadline
  // even when a credential lease lives longer than the task.
  const auto epoch_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::system_clock::now().time_since_epoch())
                            .count();
  if (epoch_ms < 0 || static_cast<uint64_t>(epoch_ms) >= session_->task_deadline_ms)
    return RangeStatus::DEADLINE;
  const auto task_time_left = std::chrono::milliseconds(
      std::min<uint64_t>(60000, session_->task_deadline_ms - static_cast<uint64_t>(epoch_ms)));
  auto reservation = session_->lease->admit(dst.size(), std::min(until, Clock::now() + task_time_left));
  auto status = reservation.status();
  if (status != RangeStatus::OK || dst.empty()) return status;
  const auto secs =
      std::chrono::duration_cast<std::chrono::seconds>(reservation.deadline() - Clock::now()).count();
  if (secs <= 0) return RangeStatus::DEADLINE;
  const auto span = std::to_string(offset) + "-" + std::to_string(offset + dst.size() - 1);
  Transfer t{reservation, dst, std::to_string(dst.size()), "bytes " + span + "/" + std::to_string(size_),
             version_};
  oss::GeneratePresignedUrlRequest req(session_->bucket, key_, oss::Http::Get);
  req.setExpires(std::time(nullptr) + secs);
  req.setVersionId(version_);
  req.HttpMetaData()["x-oss-range-behavior"] = "standard";
  const auto out = session_->signer->GeneratePresignedUrl(req);
  if (!out.isSuccess() || !out.result().starts_with(session_->expected_origin + "/"))
    return RangeStatus::SIGNING;
  using Curl = std::unique_ptr<CURL, decltype(&curl_easy_cleanup)>;
  using Headers = std::unique_ptr<curl_slist, decltype(&curl_slist_free_all)>;
  Curl c(curl_easy_init(), curl_easy_cleanup);
  if (!c) throw std::runtime_error("curl init failed");
  Headers hs(curl_slist_append(nullptr, "x-oss-range-behavior: standard"), curl_slist_free_all);
  if (!hs) throw std::bad_alloc();
  const auto opt = [&](CURLoption k, auto v) {
    if (curl_easy_setopt(c.get(), k, v) != CURLE_OK) throw std::runtime_error("curl option failed");
  };
  opt(CURLOPT_URL, out.result().c_str());
  opt(CURLOPT_PROTOCOLS_STR, "https");
  opt(CURLOPT_PROXY, "");
  opt(CURLOPT_NETRC, static_cast<long>(CURL_NETRC_IGNORED));
  opt(CURLOPT_FOLLOWLOCATION, 0L);
  opt(CURLOPT_SSL_VERIFYPEER, 1L);
  opt(CURLOPT_SSL_VERIFYHOST, 2L);
  opt(CURLOPT_NOSIGNAL, 1L);
  if (!session_->ca_bundle.empty()) opt(CURLOPT_CAINFO, session_->ca_bundle.c_str());
  opt(CURLOPT_SSLVERSION, static_cast<long>(CURL_SSLVERSION_TLSv1_2));
  const auto ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(reservation.deadline() - Clock::now()).count();
  if (ms <= 0) return RangeStatus::DEADLINE;
  opt(CURLOPT_TIMEOUT_MS, static_cast<long>(ms));
  opt(CURLOPT_NOPROGRESS, 0L);
  opt(CURLOPT_XFERINFOFUNCTION, progress);
  opt(CURLOPT_XFERINFODATA, &t);
  opt(CURLOPT_HTTP_CONTENT_DECODING, 0L);
  opt(CURLOPT_RANGE, span.c_str());
  opt(CURLOPT_HTTPHEADER, hs.get());
  opt(CURLOPT_MAXFILESIZE_LARGE, static_cast<curl_off_t>(dst.size()));
  opt(CURLOPT_HEADERFUNCTION, header);
  opt(CURLOPT_HEADERDATA, &t);
  opt(CURLOPT_WRITEFUNCTION, body);
  opt(CURLOPT_WRITEDATA, &t);
  status = reservation.status();
  if (status != RangeStatus::OK) return status;
  reservation.startCall();
  const auto rc = curl_easy_perform(c.get());
  status = reservation.status();
  if (status == RangeStatus::OK && rc == CURLE_OK && t.status && t.admitted && t.used == dst.size()) {
    reservation.completeCall(t.used);
    return status;
  }
  std::fill_n(dst.begin(), t.used, uint8_t{0});
  if (status != RangeStatus::OK) return status;
  return rc == CURLE_OPERATION_TIMEDOUT ? RangeStatus::DEADLINE : t.failure;
}
}  // namespace pangrova::resource
