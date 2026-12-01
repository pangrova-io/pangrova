// Isolated real OSS SDK + canonical retained receipt and shared lease tests.
#include "engine/resource/oss/OssScopedVersionReader.h"
#include "engine/resource/ScopedVersionReadLease.h"
#include "engine/resource/ExactRangePlan.h"
#include "pangrova/protocol/v2/task.pb.h"

#include <openssl/evp.h>
#include <sys/resource.h>
#include <array>
#include <charconv>
#include <future>
#include <iostream>
#include <thread>
#include <vector>

namespace protocolV2 = pangrova::protocol::v2;
using namespace pangrova::resource;
using Clock = StorageReadLease::Clock;
using namespace std::chrono_literals;
namespace {
constexpr size_t kLimit = kExactReadRangeBytes;
auto deadline() { return Clock::now() + 8s; }
constexpr uint64_t kSize = (uint64_t{1} << 37) + 5;

std::string hex(std::string_view value) {
  constexpr char digits[] = "0123456789abcdef";
  std::string result;
  for (unsigned char byte : value) {
    result += digits[byte >> 4];
    result += digits[byte & 15];
  }
  return result;
}
std::string framedSha(std::initializer_list<std::string> values) {
  // Independent test producer of the canonical Java receipt framing. Tests
  // additionally compare fixed Native values to actual Java-generated goldens.
  std::string framed;
  for (const auto& value : values) {
    for (int shift : {24, 16, 8, 0}) framed += static_cast<char>((value.size() >> shift) & 255);
    framed += value;
  }
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int size = 0;
  if (EVP_Digest(framed.data(), framed.size(), digest.data(), &size, EVP_sha256(), nullptr) != 1 || size != 32) {
    throw std::runtime_error("Fixture digest unavailable");
  }
  return {reinterpret_cast<const char*>(digest.data()), size};
}

protocolV2::TaskRequest fixture(std::string endpoint, bool pathStyle, std::string name, std::string version,
    uint64_t size, std::string token = "fixture-sts",
    protocolV2::OssExecutionSettings::AddressingMode mode = protocolV2::OssExecutionSettings::ADDRESSING_MODE_UNSPECIFIED) {
  protocolV2::TaskRequest task;
  // All fixture splits that share one TaskObjectReadBudget are one task.
  static const auto admittedDeadline = std::chrono::duration_cast<std::chrono::milliseconds>(
      (std::chrono::system_clock::now() + 2min).time_since_epoch()).count();
  task.set_deadline_epoch_ms(admittedDeadline);
  task.mutable_security()->set_tenant_id("tenant");
  auto& split = *task.add_splits();
  auto& storage = *task.add_worker_local_storage_bindings();
  auto* catalog = split.mutable_catalog();
  catalog->set_catalog_name("lake");
  catalog->set_connector_provider("iceberg");
  catalog->set_catalog_incarnation_id("immutable-id");
  catalog->set_catalog_revision(7);
  catalog->mutable_configuration_fingerprint()->set_algorithm(protocolV2::Checksum::ALGORITHM_SHA256);
  catalog->mutable_configuration_fingerprint()->set_digest(std::string(32, 'f'));
  const std::string key = "warehouse/" + name + ".parquet";
  const std::string uri = "oss://fixture-bucket/" + key;
  split.set_connector_id("iceberg");
  split.set_source_id("lake.db.records");
  split.set_source_snapshot("1");
  split.set_data_object_id(uri);
  split.set_opaque_location(uri);
  split.set_length(size);
  auto* detail = split.mutable_file_detail();
  detail->set_file_format(protocolV2::FILE_FORMAT_PARQUET);
  detail->mutable_iceberg()->set_read_mode(protocolV2::ICEBERG_READ_MODE_SNAPSHOT);
  detail->mutable_iceberg()->set_snapshot_id(1);
  detail->mutable_iceberg()->set_data_file_size_bytes(size);
  auto* receipt = split.mutable_exact_source_revision();
  const bool cname = mode == protocolV2::OssExecutionSettings::ADDRESSING_MODE_CNAME;
  const auto scope = framedSha({cname ? "pangrova-object-route-v2" : "pangrova-object-route-v1",
      "ordinary-source-file-v1", "OSS", "fixture-bucket", "warehouse", endpoint, "cn-hangzhou",
      "warehouse", cname ? "cname" : (pathStyle ? "true" : "false"), "", ""});
  receipt->set_provider(protocolV2::ExactObjectRevisionRef::PROVIDER_OSS);
  receipt->set_scope_sha256(scope);
  receipt->set_object_key(key);
  receipt->set_version_id(version);
  receipt->set_size_bytes(size);
  split.set_split_id("exact-source-v1:" + hex(framedSha({"pangrova-data-split-exact-v1", "iceberg",
      "lake.db.records", "1", uri, uri, "0", std::to_string(size), catalog->SerializeAsString(),
      "OSS", hex(scope), key, version, std::to_string(size)})));
  *storage.mutable_catalog() = *catalog;
  storage.set_tenant_id("tenant");
  storage.set_warehouse_uri("oss://fixture-bucket/warehouse");
  auto* settings = storage.mutable_oss();
  settings->set_endpoint(endpoint);
  settings->set_region("cn-hangzhou");
  settings->set_path_style_access(pathStyle);
  if (mode != protocolV2::OssExecutionSettings::ADDRESSING_MODE_UNSPECIFIED) settings->set_addressing_mode(mode);
  settings->set_tls_enabled(true);
  settings->set_access_key("fixture-access");
  settings->set_secret_key("fixture-secret");
  settings->set_security_token(token);
  return task;
}

template <typename Call> bool rejected(Call&& call) {
  try { call(); return false; }
  catch (const std::invalid_argument&) { return true; }
}
}  // namespace

int main(int argc, char** argv) {
  if (argc != 3 && argc != 4) return 2;
  std::string_view arg(argv[1]);
  unsigned port = 0;
  const auto [end, error] = std::from_chars(arg.data(), arg.data() + arg.size(), port);
  if (error != std::errc{} || end != arg.data() + arg.size() || !port || port > 65535) return 2;
  const std::string endpoint = "https://127.0.0.1:" + std::to_string(port);
  const std::string dnsEndpoint = "https://localhost:" + std::to_string(port);
  const std::string cnameEndpoint = "https://fixture-bucket.localhost:" + std::to_string(port);
  auto budget = std::make_shared<TaskObjectReadBudget>(64ULL * 1024 * 1024);
  auto lease = std::make_shared<StorageReadLease>(budget, Clock::now() + 2min, 2, kLimit);
  auto make = [&](const protocolV2::TaskRequest& task, const std::shared_ptr<StorageReadLease>& owner,
      size_t splitIndex = 0, bool trust = true) {
    return ScopedVersionReadLease::open(task, splitIndex, owner,
        [&](const auto& split, const auto& storage, const auto& tenant) {
          return openPrivateOssSourceReader(split, storage, tenant, trust ? argv[2] : "");
        });
  };
  auto original = [&](std::string name) {
    return fixture(endpoint, true, std::move(name), "version+/=7", kSize);
  };
  const std::string_view operation = argc == 4 ? argv[3] : "";
  // No provider factory (and therefore no signing) may be entered for
  // an expired task or a revoked credential generation.
  auto openingTask = original("valid");
  auto openingBudget = std::make_shared<TaskObjectReadBudget>(4);
  auto openingLease = std::make_shared<StorageReadLease>(openingBudget, Clock::now() + 10s, 1, 4);
  auto checkOpen = [&](RangeStatus expected) {
    bool entered = false;
    try {
      (void)ScopedVersionReadLease::open(openingTask, 0, openingLease,
          [&](const auto&, const auto&, const auto&) -> std::unique_ptr<ScopedObjectVersionReader> {
            entered = true;
            throw std::logic_error("Invalid opening reached provider");
          });
    } catch (const ScopedRangeReadError& error) {
      return !entered && error.status() == expected && openingBudget->activeReads() == 0;
    }
    return false;
  };
  const auto liveDeadline = openingTask.deadline_epoch_ms();
  openingTask.set_deadline_epoch_ms(1);
  if (!checkOpen(RangeStatus::DEADLINE)) return 41;
  openingTask.set_deadline_epoch_ms(liveDeadline);
  if (!rejected([&] { (void)make(openingTask, openingLease); })) return 43;
  // A distinct task may be revoked; the expired task cannot be renewed.
  openingBudget = std::make_shared<TaskObjectReadBudget>(4);
  openingLease = std::make_shared<StorageReadLease>(openingBudget, Clock::now() + 10s, 1, 4);
  openingLease->revokeAndDrain();
  if (!checkOpen(RangeStatus::REVOKED)) return 42;
  if (operation == "lifecycle" || operation == "task-cancel"
      || operation == "cname-lifecycle" || operation == "cname-task-cancel") {
    const bool cancel_task = operation.ends_with("task-cancel");
    const bool cname = operation.starts_with("cname-");
    auto lifecycleTask = [&](std::string name, std::string version, std::string token = "fixture-sts") {
      return fixture(cname ? cnameEndpoint : endpoint, !cname, std::move(name), std::move(version), 4,
          std::move(token), cname ? protocolV2::OssExecutionSettings::ADDRESSING_MODE_CNAME
                                  : protocolV2::OssExecutionSettings::ADDRESSING_MODE_UNSPECIFIED);
    };
    auto common = std::make_shared<TaskObjectReadBudget>(12);
    // An existing Native metadata/payload path spends the same task grant.
    {
      auto prior = common->begin(4);
      prior.startCall();
      prior.completeCall(4);
    }
    auto old = std::make_shared<StorageReadLease>(common, Clock::now() + 90s, 1, 4);
    auto newer = std::make_shared<StorageReadLease>(common, Clock::now() + 90s, 1, 4);
    auto object = make(lifecycleTask("blocked", "old"), old);
    std::array<uint8_t, 4> dst{}, second{};
    auto active = std::async(std::launch::async, [&] { return object.readAt(0, dst, Clock::now() + 30s); });
    std::string cmd;
    if (!std::getline(std::cin, cmd) || cmd != "rotate") return 21;
    if (common->activeReads() != 1 || common->requestedBytes() != 8 ||
        object.readAt(0, second, deadline()) != RangeStatus::BUSY || common->requestedBytes() != 8)
      return 22;
    auto current = make(lifecycleTask("rotated", "new", "rotated-sts"), newer);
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
    if (make(lifecycleTask("timed", "old"), lease).readAt(0, dst, Clock::now() + 1500ms) != RangeStatus::DEADLINE ||
        dst != std::array<uint8_t, 4>{})
      return 25;
    if (budget->requestedBytes() != 4 || budget->completedReturnedBytes() != 0 ||
        budget->snapshot().failed_calls != 1 || budget->activeReads() != 0)
      return 29;
    std::cout << (cancel_task ? "PASS common task cancel/drain" : "PASS credential lease revoke/drain")
              << (cname ? " with CNAME" : " with path-style") << ", shared cumulative budget, live TLS saturation, rotation, expiry, partial erasure.\n";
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
    auto reader = make(fixture(endpoint, true, "bench", "bench-v1", total), lease);
    auto start = std::chrono::steady_clock::now();
    for (size_t off = 0; off < total; off += chunk)
      if (reader.readAt(off, slab, deadline()) != RangeStatus::OK ||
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
  auto read = [&](std::string name) {
    return make(original(std::move(name)), lease).readAt(kSize - 4, dst, deadline());
  };
  if (read("valid") != RangeStatus::OK || dst != std::array<uint8_t, 4>{'a','b','c','d'}) return 3;
  auto wrongSan = make(fixture(dnsEndpoint, true, "forbidden", "old", 4), lease);
  if (wrongSan.readAt(0, dst, deadline()) != RangeStatus::TRANSPORT) return 14;
  if (make(fixture(dnsEndpoint, false, "virtual", "version+/=7", kSize), lease)
      .readAt(kSize - 4, dst, deadline()) != RangeStatus::OK) return 15;
  if (read("unicode-雪") != RangeStatus::OK || dst != std::array<uint8_t, 4>{'a','b','c','d'}) return 30;
  for (auto key : {"ignored", "wrong-range", "wrong-version", "wrong-size", "forged-200",
      "range416", "error-body", "redirect", "other203", "duplicate-range", "oversized-headers",
      "chunked", "encoded", "denied", "duplicate-encoding", "duplicate-version", "missing-version"}) {
    dst.fill(42);
    const auto expected = std::string_view(key) == "denied" ? RangeStatus::AUTHORIZATION : RangeStatus::RESPONSE;
    const auto start = Clock::now();
    if (read(key) != expected || dst != std::array<uint8_t, 4>{42,42,42,42} || Clock::now() - start > 3s) {
      std::cerr << key << ": unexpected status/body\n";
      return 4;
    }
  }
  dst.fill(42);
  if (read("short") != RangeStatus::TRANSPORT || dst != std::array<uint8_t, 4>{0,0,0,42}) return 5;
  // A true bucket-bound CNAME must neither prepend the bucket to its host nor append it to the resource path.
  using Mode = protocolV2::OssExecutionSettings;
  auto cnameTask = [&](std::string version) {
    return fixture(cnameEndpoint, false, "cname-historical", std::move(version), 4,
        "fixture-sts", Mode::ADDRESSING_MODE_CNAME);
  };
  auto cnameOldTask = cnameTask("old");
  auto cnameOld = make(cnameOldTask, lease);
  auto cnameNew = make(cnameTask("new"), lease);
  if (cnameOld.readAt(0, dst, deadline()) != RangeStatus::OK || dst != std::array<uint8_t,4>{'o','l','d','!'}
      || cnameNew.readAt(0, dst, deadline()) != RangeStatus::OK || dst != std::array<uint8_t,4>{'n','e','w','!'}
      || cnameOld.readAt(0, dst, deadline()) != RangeStatus::OK || dst != std::array<uint8_t,4>{'o','l','d','!'})
    return 36;
  auto wrongMode = cnameOldTask;
  wrongMode.mutable_worker_local_storage_bindings(0)->mutable_oss()->clear_addressing_mode();
  if (!rejected([&] { (void)make(wrongMode, lease); })) return 37;
  wrongMode = cnameOldTask;
  wrongMode.mutable_worker_local_storage_bindings(0)->mutable_oss()->set_path_style_access(true);
  if (!rejected([&] { (void)make(wrongMode, lease); })) return 38;
  // Single-label localhost is not an admitted custom DNS origin: the Java V2 SDK
  // deliberately interprets that endpoint as path-style even when CNAME is selected.
  if (!rejected([&] {
        (void)make(fixture(dnsEndpoint, false, "forbidden", "old", 4,
            "fixture-sts", Mode::ADDRESSING_MODE_CNAME), lease);
      })) return 40;
  // The independent test producer must match the same fixed golden proven by the Java API test.
  const auto golden = fixture("https://custom.example", false, "data", "version", 5,
      "fixture-sts", Mode::ADDRESSING_MODE_CNAME);
  if (hex(golden.splits(0).exact_source_revision().scope_sha256())
      != "c2a11b12962f2159016c0ffee4112476845e7d1de2ec49eb21006860968c655e") return 39;
  (void)make(golden, lease);  // Authority creation is local only; no network call.
  auto historical = make(fixture(endpoint, true, "historical", "old", 4), lease);
  auto newer = make(fixture(endpoint, true, "historical", "new", 4), lease);
  if (historical.readAt(0, dst, deadline()) != RangeStatus::OK
      || dst != std::array<uint8_t,4>{'o','l','d','!'}) return 31;
  if (newer.readAt(0, dst, deadline()) != RangeStatus::OK
      || dst != std::array<uint8_t,4>{'n','e','w','!'}) return 32;
  if (historical.readAt(0, dst, deadline()) != RangeStatus::OK
      || dst != std::array<uint8_t,4>{'o','l','d','!'}) return 33;
  // Metadata is an explicit joined HEAD through the same retained reader,
  // with actual timestamp/ETag and no payload reservation (even large size).
  const auto metadataBefore = budget->snapshot();
  auto statStatus = [&](const ScopedVersionReadLease& reader, StorageReadLease::Deadline until) {
    try {
      (void)reader.statExact(until);
      return RangeStatus::OK;
    } catch (const ScopedRangeReadError& failure) {
      return failure.status();
    }
  };
  auto requireStat = [&](const ScopedVersionReadLease& reader, const std::string& version, uint64_t size,
      std::optional<std::string> etag) {
    const auto actual = reader.statExact(deadline());
    return actual.version == version && actual.size == size && actual.etag == etag &&
        actual.lastModified == std::chrono::sys_seconds{1445412480s};
  };
  auto large = make(original("valid"), lease);
  if (!requireStat(large, "version+/=7", kSize, "\"version+/=7-etag\"") ||
      !requireStat(historical, "old", 4, "\"old-etag\"") ||
      !requireStat(newer, "new", 4, "\"new-etag\"") ||
      !requireStat(historical, "old", 4, "\"old-etag\"") ||
      !requireStat(cnameOld, "old", 4, "\"old-etag\"") ||
      !requireStat(cnameNew, "new", 4, "\"new-etag\"") ||
      !requireStat(cnameOld, "old", 4, "\"old-etag\"")) return 51;
  auto absentEtag = make(original("stat-absent-etag"), lease);
  if (!requireStat(absentEtag, "version+/=7", kSize, std::nullopt)) return 52;
  for (auto key : {"stat-missing", "stat-denied", "stat-wrong-size", "stat-no-modified"}) {
    auto object = make(original(key), lease);
    const auto expected = std::string_view(key) == "stat-denied" ? RangeStatus::AUTHORIZATION : RangeStatus::RESPONSE;
    if (statStatus(object, deadline()) != expected) return 53;
  }
  const auto metadataAfter = budget->snapshot();
  if (metadataAfter.metadata_calls - metadataBefore.metadata_calls != 12 ||
      metadataAfter.failed_calls - metadataBefore.failed_calls != 4 ||
      metadataAfter.payload_calls != metadataBefore.payload_calls ||
      metadataAfter.requested_bytes != metadataBefore.requested_bytes ||
      metadataAfter.returned_bytes != metadataBefore.returned_bytes || budget->activeReads() != 0) return 54;
  auto expiring = fixture(endpoint, true, "expired-task", "old", 4);
  const auto expires = std::chrono::system_clock::now() + 1s;
  expiring.set_deadline_epoch_ms(std::chrono::duration_cast<std::chrono::milliseconds>(
      expires.time_since_epoch()).count());
  auto expiringBudget = std::make_shared<TaskObjectReadBudget>(4);
  auto expiringLease = std::make_shared<StorageReadLease>(expiringBudget, Clock::now() + 10s, 1, 4);
  auto expiredReader = make(expiring, expiringLease);
  std::this_thread::sleep_until(expires);
  const auto before = budget->requestedBytes();
  if (expiredReader.readAt(0, dst, deadline()) != RangeStatus::DEADLINE
      || statStatus(expiredReader, deadline()) != RangeStatus::DEADLINE
      || expiringBudget->requestedBytes() != 0 || expiringBudget->snapshot().metadata_calls != 0
      || budget->requestedBytes() != before) return 16;
  auto object = make(original("unused"), lease);
  if (object.readAt(kSize, {}, deadline()) != RangeStatus::OK
      || object.readAt(kSize-3, dst, deadline()) != RangeStatus::INVALID_RANGE
      || object.readAt(UINT64_MAX, dst, deadline()) != RangeStatus::INVALID_RANGE
      || object.readAt(kSize, {}, Clock::now()) != RangeStatus::DEADLINE) return 6;
  const auto valid = original("forbidden");
  auto tweak = [&](auto change) {
    auto task = valid;
    change(*task.mutable_worker_local_storage_bindings(0));
    return rejected([&] { (void)make(task, lease); });
  };
  if (!tweak([](auto& s) { s.mutable_s3(); }) || !tweak([](auto& s) { s.clear_oss(); })
      || !tweak([](auto& s) { s.set_tenant_id("other"); })
      || !tweak([](auto& s) { s.mutable_catalog()->set_catalog_revision(8); })
      || !tweak([](auto& s) { s.mutable_oss()->set_tls_enabled(false); })
      || !tweak([](auto& s) { s.mutable_oss()->clear_secret_key(); })
      || !tweak([](auto& s) { s.mutable_oss()->set_region("cn-shanghai"); })
      || !tweak([](auto& s) { s.mutable_oss()->set_path_style_access(false); })
      || !tweak([](auto& s) { s.mutable_oss()->set_endpoint("https://other.invalid"); })
      || !tweak([](auto& s) { s.set_warehouse_uri("s3://fixture-bucket/a"); })
      || !tweak([](auto& s) { s.set_warehouse_uri("oss://fixture-bucket/%2e%2e"); })
      || !tweak([](auto& s) { s.set_warehouse_uri("oss://fixture-bucket/a%2fb"); })
      || !tweak([](auto& s) { s.set_warehouse_uri("oss://fixture-bucket/warehouse%20owned"); })) return 7;
  for (auto bad : {"https://user@localhost", "https://0177.0.0.1", "https://localhost/path"}) {
    if (!rejected([&] { (void)make(fixture(bad, true, "forbidden", "old", 4), lease); })) return 34;
  }
  auto dup = valid;
  *dup.add_worker_local_storage_bindings() = valid.worker_local_storage_bindings(0);
  if (!rejected([&] { (void)make(dup, lease); }) || !rejected([&] { (void)make(valid, lease, 1); })) return 8;
  for (auto key : {"../outside", "dir/../outside", "/prefix", "x//y", "https://other", "dir/%2e%2e/x"})
    if (!rejected([&] { (void)make(fixture(endpoint,true,key,"old",4),lease); })) return 9;
  if (!rejected([&] { (void)make(fixture(endpoint,true,"inside","null",4),lease); })) return 10;
  auto receiptTweak = [&](auto change) {
    auto task = valid;
    change(*task.mutable_splits(0));
    return rejected([&] { (void)make(task, lease); });
  };
  if (!receiptTweak([](auto& s) { s.mutable_exact_source_revision()->set_version_id("latest"); })
      || !receiptTweak([](auto& s) { s.mutable_exact_source_revision()->set_scope_sha256(std::string(32,0)); })
      || !receiptTweak([](auto& s) { s.clear_exact_source_revision(); })
      || !receiptTweak([](auto& s) { s.mutable_file_detail()->mutable_iceberg()->add_delete_files(); })
      || !receiptTweak([](auto& s) { s.mutable_exact_source_revision()->set_provider(protocolV2::ExactObjectRevisionRef::PROVIDER_S3); })) return 35;
  if (make(valid, lease, 0, false).readAt(0,dst,deadline()) != RangeStatus::TRANSPORT) return 11;
  {
    auto admitted = lease->admit(kLimit-1, deadline());
    if (admitted.status() != RangeStatus::OK || object.readAt(0,dst,deadline()) != RangeStatus::BUSY
        || lease->admit(kLimit+1,deadline()).status() != RangeStatus::INVALID_RANGE) return 12;
  }
  lease->revokeAndDrain();
  if (object.readAt(0,dst,deadline()) != RangeStatus::REVOKED
      || statStatus(object, deadline()) != RangeStatus::REVOKED) return 13;
  std::cout << "PASS shared exact OSS SPI, original receipt, budget admission, TLS, historical versions and bounded rejection.\n";
  return 0;
}
