// Native component qualification only. No Product or Worker routing changes.
// Borrowed output is unpublished/invalid until 'read' returns true.
#include <alibabacloud/oss/OssClient.h>
#include <curl/curl.h>
#include <openssl/evp.h>
#include <sys/resource.h>

#include <array>
#include <charconv>
#include <chrono>
#include <cstring>
#include <ctime>
#include <iostream>
#include <memory>
#include <span>
#include <string_view>
#include <vector>

namespace oss = AlibabaCloud::OSS;
namespace {
constexpr uint64_t kSize = (uint64_t{1} << 37) + 5;
constexpr size_t kLimit = 8 * 1024 * 1024, kHeaderLimit = 16 * 1024;
bool ieq(std::string_view a, std::string_view b) {
  if (a.size() != b.size())
    return false;
  for (size_t i = 0; i < a.size(); i++) {
    auto x = a[i];
    if (x >= 'A' && x <= 'Z')
      x = char(x + ('a' - 'A'));
    if (x != b[i])
      return false;
  }
  return true;
}
std::string_view trim(std::string_view v) {
  const auto p = v.find_first_not_of(" \t\r\n");
  return p == v.npos ? std::string_view{} : v.substr(p, v.find_last_not_of(" \t\r\n") - p + 1);
}
struct Transfer {
  std::span<uint8_t> dst;
  std::string length, range, version;
  size_t headerBytes{}, used{}, calls{};
  unsigned matched{};
  bool status{}, admitted{};
};
size_t header(char* p, size_t size, size_t n, void* ctx) noexcept {
  auto& t = *static_cast<Transfer*>(ctx);
  if (size != 1 || n > kHeaderLimit - t.headerBytes)
    return 0;
  t.headerBytes += n;
  const auto h = trim({p, n});
  if (h.starts_with("HTTP/")) {
    auto k = h.find(' ');
    if (t.status || k == h.npos)
      return 0;
    auto code = trim(h.substr(k + 1));
    auto next = code.find(' ');
    if (code.substr(0, next) != "206")
      return 0;  // every non-206 aborts before ANY response body
    t.status = true;
    return n;
  }
  if (!t.status || t.admitted)
    return 0;  // no unsolicited trailers
  if (h.empty()) {
    t.admitted = t.matched == 7;
    return t.admitted ? n : 0;
  }
  auto k = h.find(':');
  if (k == h.npos || k == 0)
    return 0;
  const auto name = h.substr(0, k), value = trim(h.substr(k + 1));
  unsigned bit = 0;
  if (ieq(name, "content-length")) {
    if (value != t.length)
      return 0;
    bit = 1;
  }
  if (ieq(name, "content-range")) {
    if (value != t.range)
      return 0;
    bit = 2;
  }
  if (ieq(name, "x-oss-version-id")) {
    if (value != t.version)
      return 0;
    bit = 4;
  }
  if (ieq(name, "transfer-encoding") || (ieq(name, "content-encoding") && !ieq(value, "identity")))
    return 0;
  if (bit & t.matched)
    return 0;
  t.matched |= bit;
  return n;
}
size_t body(char* p, size_t size, size_t n, void* ctx) noexcept {
  auto& t = *static_cast<Transfer*>(ctx);
  ++t.calls;
  if (!t.admitted || size != 1 || n > t.dst.size() - t.used)
    return 0;
  std::memcpy(t.dst.data() + t.used, p, n);
  t.used += n;
  return n;
}
struct Observation {
  bool ok;
  size_t used, calls;
};
Observation read(oss::OssClient& client, const std::string& key, std::string version, uint64_t total,
                 uint64_t offset, std::span<uint8_t> dst) {
  if (version.empty() || version == "null" || offset > total || dst.size() > kLimit ||
      dst.size() > total - offset)
    throw std::invalid_argument("exact immutable range is outside bounds");
  if (dst.empty())
    return {true, 0, 0};
  const auto span = std::to_string(offset) + "-" + std::to_string(offset + dst.size() - 1);
  Transfer t{dst, std::to_string(dst.size()), "bytes " + span + "/" + std::to_string(total), version};
  oss::GeneratePresignedUrlRequest req("fixture-bucket", key, oss::Http::Get);
  req.setExpires(std::time(nullptr) + 60);
  req.setVersionId(version);
  req.HttpMetaData()["x-oss-range-behavior"] = "standard";
  // Do not expose the query-bearing URL outside this function; it is an in-memory bearer.
  const auto out = client.GeneratePresignedUrl(req);
  if (!out.isSuccess())
    return {false, 0, 0};
  using Curl = std::unique_ptr<CURL, decltype(&curl_easy_cleanup)>;
  using Headers = std::unique_ptr<curl_slist, decltype(&curl_slist_free_all)>;
  Curl c(curl_easy_init(), curl_easy_cleanup);
  if (!c)
    throw std::runtime_error("curl init failed");
  Headers hs(curl_slist_append(nullptr, "x-oss-range-behavior: standard"), curl_slist_free_all);
  if (!hs)
    throw std::bad_alloc();
  const auto opt = [&](CURLoption k, auto v) {
    if (curl_easy_setopt(c.get(), k, v) != CURLE_OK)
      throw std::runtime_error("curl option failed");
  };
  opt(CURLOPT_URL, out.result().c_str());
  opt(CURLOPT_PROTOCOLS_STR,
      "http");  // only synthetic 127.0.0.1 in this harness; production MUST allow only https
  opt(CURLOPT_PROXY, "");
  opt(CURLOPT_NETRC, static_cast<long>(CURL_NETRC_IGNORED));
  opt(CURLOPT_FOLLOWLOCATION, 0L);
  opt(CURLOPT_SSL_VERIFYPEER, 1L);
  opt(CURLOPT_SSL_VERIFYHOST, 2L);
  opt(CURLOPT_NOSIGNAL, 1L);
  opt(CURLOPT_CONNECTTIMEOUT_MS, 1000L);
  opt(CURLOPT_TIMEOUT_MS, 4000L);
  opt(CURLOPT_HTTP_CONTENT_DECODING, 0L);
  opt(CURLOPT_RANGE, span.c_str());
  opt(CURLOPT_HTTPHEADER, hs.get());
  opt(CURLOPT_MAXFILESIZE_LARGE, static_cast<curl_off_t>(dst.size()));
  opt(CURLOPT_HEADERFUNCTION, header);
  opt(CURLOPT_HEADERDATA, &t);
  opt(CURLOPT_WRITEFUNCTION, body);
  opt(CURLOPT_WRITEDATA, &t);
  const auto rc = curl_easy_perform(c.get());
  return {rc == CURLE_OK && t.status && t.admitted && t.used == dst.size(), t.used, t.calls};
}
}  // namespace
int main(int argc, char** argv) {
  if (argc != 2 && argc != 3)
    return 2;
  std::string_view arg(argv[1]);
  unsigned port{};
  auto [end, ec] = std::from_chars(arg.begin(), arg.end(), port);
  if (ec != std::errc{} || end != arg.end() || port == 0 || port > 65535)
    return 2;
  oss::InitializeSdk();
  struct Sdk {
    ~Sdk() { oss::ShutdownSdk(); }
  } sdk;
  oss::ClientConfiguration cfg;
  cfg.scheme = oss::Http::HTTP;
  cfg.isPathStyle = true;
  cfg.signatureVersion = oss::SignatureVersionType::V4;
  oss::OssClient client("http://127.0.0.1:" + std::to_string(port), "fixture-access", "fixture-secret",
                        "fixture-sts", cfg);
  client.SetRegion("cn-hangzhou");
  if (argc == 3) {
    std::string_view arg2(argv[2]);
    size_t chunk = 0;
    auto [tail, err] = std::from_chars(arg2.begin(), arg2.end(), chunk);
    if (err != std::errc{} || tail != arg2.end() || (chunk != 1024 * 1024 && chunk != kLimit))
      return 2;
    constexpr size_t total = 64 * 1024 * 1024;
    std::vector<uint8_t> slab(chunk);
    using Md = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>;
    Md md(EVP_MD_CTX_new(), EVP_MD_CTX_free);
    if (!md || !EVP_DigestInit_ex(md.get(), EVP_sha256(), nullptr))
      return 8;
    auto start = std::chrono::steady_clock::now();
    for (size_t off = 0; off < total; off += chunk)
      if (!read(client, "bench", "bench-v1", total, off, slab).ok ||
          !EVP_DigestUpdate(md.get(), slab.data(), slab.size()))
        return 8;
    const double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    unsigned int n{};
    unsigned char digest[EVP_MAX_MD_SIZE]{};
    if (!EVP_DigestFinal_ex(md.get(), digest, &n) || n != 32)
      return 8;
    struct rusage ru{};
    if (getrusage(RUSAGE_SELF, &ru))
      return 8;
    std::cout << chunk << " " << secs << " " << ru.ru_maxrss << " ";
    constexpr char hex[] = "0123456789abcdef";
    for (unsigned i = 0; i < n; i++) std::cout << hex[digest[i] >> 4] << hex[digest[i] & 15];
    std::cout << "\n";
    return 0;
  }
  std::array<uint8_t, 4> dst{};
  auto r = [&](const std::string& key) { return read(client, key, "version+/=7", kSize, kSize - 4, dst); };
  if (!r("valid").ok || dst != std::array<uint8_t, 4>{'a', 'b', 'c', 'd'})
    return 3;
  for (const auto key :
       {"ignored", "wrong-range", "wrong-version", "wrong-size", "forged-200", "range416", "error-body",
        "redirect", "other203", "duplicate-range", "oversized-headers", "chunked", "encoded"}) {
    auto v = r(key);
    if (v.ok || v.calls || v.used) {
      std::cerr << key << " not rejected before body\n";
      return 4;
    }
  }
  auto s = r("short");
  if (s.ok || s.used != 3)
    return 5;
  if (!read(client, "unused", "v", kSize, kSize, {}).ok)
    return 6;
  for (auto off : {kSize - 3, UINT64_MAX}) {
    try {
      read(client, "unused", "v", kSize, off, dst);
      return 7;
    } catch (const std::invalid_argument&) {
    }
  }
  std::cout << "PASS 15 stable V4 wire requests; 13 invalid responses aborted at headers, zero body "
               "callbacks. Verified 4B tail and rejected truncation.\n";
}
