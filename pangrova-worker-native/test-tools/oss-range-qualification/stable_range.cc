#include <openssl/evp.h>
#include <sys/resource.h>

#include <array>
#include <charconv>
#include <future>
#include <iostream>
#include <vector>

#include "pangrova/protocol/v2/task.pb.h"
#include "providers/oss/OssRangeReader.h"

namespace pb = pangrova::protocol::v2;
using namespace pangrova::resource;
using Clock = StorageReadLease::Clock;
using namespace std::chrono_literals;
namespace {
constexpr size_t kLimit = 8 * 1024 * 1024;
constexpr uint64_t kSize = (uint64_t{1} << 37) + 5;
auto deadline() { return Clock::now() + 8s; }
pb::TaskRequest fixture(unsigned port) {
  pb::TaskRequest task;
  task.set_deadline_epoch_ms(std::chrono::duration_cast<std::chrono::milliseconds>(
                                 (std::chrono::system_clock::now() + 2min).time_since_epoch())
                                 .count());
  task.mutable_security()->set_tenant_id("owner");
  auto* c = task.add_splits()->mutable_catalog();
  c->set_catalog_name("catalog");
  c->set_catalog_incarnation_id("immutable-id");
  c->set_catalog_revision(7);
  c->set_connector_provider("lance");
  c->mutable_configuration_fingerprint()->set_algorithm(pb::Checksum::ALGORITHM_SHA256);
  c->mutable_configuration_fingerprint()->set_digest(std::string(32, 'f'));
  auto* s = task.add_worker_local_storage_bindings();
  *s->mutable_catalog() = *c;
  s->set_tenant_id("owner");
  s->set_warehouse_uri("oss://fixture-bucket/warehouse%20owned");
  auto* o = s->mutable_oss();
  o->set_endpoint("https://127.0.0.1:" + std::to_string(port));
  o->set_region("cn-hangzhou");
  o->set_path_style_access(true);
  o->set_tls_enabled(true);
  o->set_access_key("fixture-access");
  o->set_secret_key("fixture-secret");
  o->set_security_token("fixture-sts");
  return task;
}
template <class F>
bool rejected(F f) {
  try {
    f();
    return false;
  } catch (const std::invalid_argument&) {
    return true;
  }
}
}  // namespace
int main(int argc, char** argv) {
  if (argc != 3 && argc != 4) return 2;
  std::string_view arg(argv[1]);
  unsigned port{};
  auto [end, ec] = std::from_chars(arg.begin(), arg.end(), port);
  if (ec != std::errc{} || end != arg.end() || !port || port > 65535) return 2;
  const auto task = fixture(port);
  auto budget = std::make_shared<TaskObjectReadBudget>(64ULL * 1024 * 1024);
  auto lease = std::make_shared<StorageReadLease>(budget, Clock::now() + 2min, 2, kLimit);
  auto make = [&](const auto& t) { return OssRangeReader(t, 0, lease, argv[2]); };
  auto reader = make(task);
  if (argc == 4 && (std::string_view(argv[3]) == "lifecycle" || std::string_view(argv[3]) == "task-cancel")) {
    const bool cancel_task = std::string_view(argv[3]) == "task-cancel";
    auto common = std::make_shared<TaskObjectReadBudget>(12);
    // An existing Native metadata/payload path spends the same task grant.
    {
      auto prior = common->begin(4);
      prior.startCall();
      prior.completeCall(4);
    }
    auto old = std::make_shared<StorageReadLease>(common, Clock::now() + 90s, 1, 4);
    auto newer = std::make_shared<StorageReadLease>(common, Clock::now() + 90s, 1, 4);
    auto object = OssRangeReader(task, 0, old, argv[2]).open("blocked", "old", 4);
    std::array<uint8_t, 4> dst{}, second{};
    auto active = std::async(std::launch::async, [&] { return object.readAt(0, dst, Clock::now() + 30s); });
    std::string cmd;
    if (!std::getline(std::cin, cmd) || cmd != "rotate") return 21;
    if (common->activeReads() != 1 || common->requestedBytes() != 8 ||
        object.readAt(0, second, deadline()) != RangeStatus::BUSY || common->requestedBytes() != 8)
      return 22;
    auto rotated = task;
    rotated.mutable_worker_local_storage_bindings(0)->mutable_oss()->set_security_token("rotated-sts");
    auto current = OssRangeReader(rotated, 0, newer, argv[2]).open("rotated", "new", 4);
    if (current.readAt(0, second, deadline()) != RangeStatus::OK ||
        second != std::array<uint8_t, 4>{1, 2, 3, 4})
      return 23;
    if (common->requestedBytes() != 12 ||
        current.readAt(0, second, deadline()) != RangeStatus::BUDGET_EXHAUSTED ||
        common->requestedBytes() != 12)
      return 26;
    if (cancel_task)
      common->stopAndDrain();
    else
      old->revokeAndDrain();
    if (active.get() != RangeStatus::REVOKED || object.readAt(0, dst, deadline()) != RangeStatus::REVOKED ||
        dst != std::array<uint8_t, 4>{})
      return 24;
    const auto stats = common->snapshot();
    if (common->activeReads() != 0 || stats.requested_bytes != 12 || stats.returned_bytes != 8 ||
        stats.payload_calls != 3 || stats.failed_calls != 1 || stats.s3_sdk_attempts != 0)
      return 27;
    const auto post = cancel_task ? RangeStatus::REVOKED : RangeStatus::BUDGET_EXHAUSTED;
    if (current.readAt(0, second, deadline()) != post) return 28;
    if (reader.open("timed", "old", 4).readAt(0, dst, Clock::now() + 1500ms) != RangeStatus::DEADLINE ||
        dst != std::array<uint8_t, 4>{})
      return 25;
    if (budget->requestedBytes() != 4 || budget->completedReturnedBytes() != 0 ||
        budget->snapshot().failed_calls != 1 || budget->activeReads() != 0)
      return 29;
    std::cout << (cancel_task ? "PASS common task cancel/drain" : "PASS credential lease revoke/drain")
              << ", shared cumulative budget, live TLS saturation, rotation, expiry, partial erasure.\n";
    return 0;
  }
  if (argc == 4) {
    std::string_view arg2(argv[3]);
    size_t chunk = 0;
    auto [tail, err] = std::from_chars(arg2.begin(), arg2.end(), chunk);
    if (err != std::errc{} || tail != arg2.end() || (chunk != 1024 * 1024 && chunk != kLimit)) return 2;
    constexpr size_t total = 64 * 1024 * 1024;
    std::vector<uint8_t> slab(chunk);
    using Md = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>;
    Md md(EVP_MD_CTX_new(), EVP_MD_CTX_free);
    if (!md || !EVP_DigestInit_ex(md.get(), EVP_sha256(), nullptr)) return 8;
    auto start = std::chrono::steady_clock::now();
    for (size_t off = 0; off < total; off += chunk)
      if (reader.open("bench", "bench-v1", total).readAt(off, slab, deadline()) != RangeStatus::OK ||
          !EVP_DigestUpdate(md.get(), slab.data(), slab.size()))
        return 8;
    const double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    unsigned int n{};
    unsigned char digest[EVP_MAX_MD_SIZE]{};
    if (!EVP_DigestFinal_ex(md.get(), digest, &n) || n != 32) return 8;
    struct rusage ru{};
    if (getrusage(RUSAGE_SELF, &ru)) return 8;
    if (budget->requestedBytes() != total || budget->completedReturnedBytes() != total ||
        budget->snapshot().payload_calls != total / chunk || budget->snapshot().failed_calls != 0 ||
        budget->activeReads() != 0)
      return 17;
    std::cout << chunk << " " << secs << " " << ru.ru_maxrss << " ";
    constexpr char hex[] = "0123456789abcdef";
    for (unsigned i = 0; i < n; i++) std::cout << hex[digest[i] >> 4] << hex[digest[i] & 15];
    std::cout << "\n";
    return 0;
  }
  std::array<uint8_t, 4> dst{};
  auto read = [&](auto key) {
    return reader.open(key, "version+/=7", kSize).readAt(kSize - 4, dst, deadline());
  };
  if (read("valid") != RangeStatus::OK || dst != std::array<uint8_t, 4>{'a', 'b', 'c', 'd'}) return 3;
  auto dns = task;
  auto* settings = dns.mutable_worker_local_storage_bindings(0)->mutable_oss();
  settings->set_endpoint("https://localhost:" + std::to_string(port));
  if (make(dns).open("forbidden", "v", 4).readAt(0, dst, deadline()) != RangeStatus::TRANSPORT) return 14;
  settings->set_path_style_access(false);
  if (make(dns).open("virtual", "version+/=7", kSize).readAt(kSize - 4, dst, deadline()) != RangeStatus::OK)
    return 15;
  for (auto key :
       {"ignored", "wrong-range", "wrong-version", "wrong-size", "forged-200", "range416", "error-body",
        "redirect", "other203", "duplicate-range", "oversized-headers", "chunked", "encoded", "denied"}) {
    dst.fill(42);
    auto expected = std::string_view(key) == "denied" ? RangeStatus::AUTHORIZATION : RangeStatus::RESPONSE;
    if (read(key) != expected || dst != std::array<uint8_t, 4>{42, 42, 42, 42}) {
      std::cerr << key << ": unexpected status/body\n";
      return 4;
    }
  }
  dst.fill(42);
  if (read("short") != RangeStatus::TRANSPORT || dst != std::array<uint8_t, 4>{0, 0, 0, 42}) return 5;
  auto past = task;
  past.set_deadline_epoch_ms(1);
  const auto before = budget->requestedBytes();
  if (make(past).open("expired-task", "v", 4).readAt(0, dst, deadline()) != RangeStatus::DEADLINE ||
      budget->requestedBytes() != before)
    return 16;
  auto obj = reader.open("unused", "v", kSize);
  if (obj.readAt(kSize, {}, deadline()) != RangeStatus::OK ||
      obj.readAt(kSize - 3, dst, deadline()) != RangeStatus::INVALID_RANGE ||
      obj.readAt(UINT64_MAX, dst, deadline()) != RangeStatus::INVALID_RANGE ||
      obj.readAt(kSize, {}, Clock::now()) != RangeStatus::DEADLINE)
    return 6;
  auto tweak = [&](auto f) {
    auto t = task;
    f(*t.mutable_worker_local_storage_bindings(0));
    return rejected([&] { make(t); });
  };
  if (!tweak([](auto& s) { s.mutable_s3(); }) || !tweak([](auto& s) { s.clear_oss(); }) ||
      !tweak([](auto& s) { s.set_tenant_id("other"); }) ||
      !tweak([](auto& s) { s.mutable_catalog()->set_catalog_revision(8); }) ||
      !tweak([](auto& s) { s.mutable_oss()->set_tls_enabled(false); }) ||
      !tweak([](auto& s) { s.mutable_oss()->clear_secret_key(); }) ||
      !tweak([](auto& s) { s.mutable_oss()->set_path_style_access(false); }) ||
      !tweak([](auto& s) { s.mutable_oss()->set_endpoint("https://user@localhost"); }) ||
      !tweak([](auto& s) { s.mutable_oss()->set_endpoint("https://0177.0.0.1"); }) ||
      !tweak([](auto& s) { s.set_warehouse_uri("s3://fixture-bucket/a"); }) ||
      !tweak([](auto& s) { s.set_warehouse_uri("oss://fixture-bucket/%2e%2e"); }) ||
      !tweak([](auto& s) { s.set_warehouse_uri("oss://fixture-bucket/a%2fb"); }))
    return 7;
  auto dup = task;
  *dup.add_worker_local_storage_bindings() = task.worker_local_storage_bindings(0);
  if (!rejected([&] { make(dup); }) || !rejected([&] { OssRangeReader no_split(task, 1, lease); })) return 8;
  for (auto key : {"../outside", "dir/../outside", "/prefix", "x//y", "https://other", "dir/%2e%2e/x"})
    if (!rejected([&] { reader.open(key, "v", 4); })) return 9;
  if (!rejected([&] { reader.open("inside", "null", 4); })) return 10;
  if (OssRangeReader(task, 0, lease).open("no-ca", "v", 4).readAt(0, dst, deadline()) !=
      RangeStatus::TRANSPORT)
    return 11;
  {
    auto a = lease->admit(kLimit - 1, deadline());
    if (a.status() != RangeStatus::OK || obj.readAt(0, dst, deadline()) != RangeStatus::BUSY ||
        lease->admit(kLimit + 1, deadline()).status() != RangeStatus::INVALID_RANGE)
      return 12;
  }
  lease->revokeAndDrain();
  if (obj.readAt(0, dst, deadline()) != RangeStatus::REVOKED) return 13;
  std::cout
      << "PASS exact typed scope, byte admission, validated TLS, 17 V4 wire requests and partial erasure.\n";
}
