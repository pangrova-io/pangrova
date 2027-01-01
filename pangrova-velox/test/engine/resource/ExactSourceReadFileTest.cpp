#include "ExactSourceIdentityFixture.h"
#include "TestMemoryHelper.h"
#include "engine/delete/EqualityDeleteKey.h"
#include "engine/delete/EqualityDeleteKeyBudget.h"
#include "engine/delete/io/DeleteFileReader.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/ExactSourceReadFile.h"
#include "engine/resource/FileContentIdentity.h"
#include "engine/resource/TaskReadBuffer.h"

#include <gtest/gtest.h>
#include <algorithm>
#include <array>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <stdexcept>
#include <utility>

namespace pangrova::resource::test {
namespace {
using namespace fixture;
using namespace protocol::v2;

ObjectStoreExecutionBinding authority(const DataSplit& split) {
  ObjectStoreExecutionBinding storage;
  *storage.mutable_catalog() = split.catalog();
  storage.set_tenant_id("tenant");
  storage.set_warehouse_uri("s3://bucket/warehouse");
  auto* s3 = storage.mutable_s3();
  s3->set_endpoint("http://127.0.0.1:9000");
  s3->set_region("test-region");
  s3->set_path_style_access(true);
  s3->set_tls_enabled(false);
  s3->set_access_key("fixture");
  s3->set_secret_key("fixture-secret");
  return storage;
}

ObjectStoreExecutionBinding ossAuthority(const DataSplit& split) {
  ObjectStoreExecutionBinding storage;
  *storage.mutable_catalog() = split.catalog();
  storage.set_tenant_id("tenant");
  storage.set_warehouse_uri("oss://bucket/warehouse");
  auto* oss = storage.mutable_oss();
  oss->set_endpoint("https://127.0.0.1:9000");
  oss->set_region("cn-hangzhou");
  oss->set_path_style_access(true);
  oss->set_tls_enabled(true);
  oss->set_access_key("fixture");
  oss->set_secret_key("fixture-secret");
  return storage;
}

uint64_t epochMillis() {
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count());
}

TaskRequest task(const DataSplit& split, const ObjectStoreExecutionBinding& storage,
    const std::string& tenant = "tenant") {
  TaskRequest request;
  *request.add_splits() = split;
  *request.add_worker_local_storage_bindings() = storage;
  request.mutable_security()->set_tenant_id(tenant);
  request.set_deadline_epoch_ms(epochMillis() + 30000);
  return request;
}

// Test-only in-process capability; no provider wire or Native OSS SDK claim.
// It observes the exact local factory selection and the adapter's one budget.
struct ReaderProbe {
  unsigned calls = 0;
  uint64_t bytes = 0;
  bool destroyed = false;
  std::function<void(unsigned)> afterRead;
  ScopedRangeReadContext::Clock::time_point until{};
};

class ProbeReader final : public ScopedObjectVersionReader {
 public:
  explicit ProbeReader(std::shared_ptr<ReaderProbe> probe) : probe_(std::move(probe)) {}
  ~ProbeReader() override { probe_->destroyed = true; }

  void readRange(uint64_t, uint64_t count, char* destination,
      const ScopedRangeReadContext& context) const override {
    if (!context.stopped || context.stopped() || !context.beforeCall
        || context.deadline <= ScopedRangeReadContext::Clock::now()
        || context.deadline == ScopedRangeReadContext::Clock::time_point::max()) {
      throw std::logic_error("Private reader lacks a live bounded operation");
    }
    context.beforeCall();
    ++probe_->calls;
    probe_->bytes += count;
    probe_->until = context.deadline;
    std::fill_n(destination, count, 'r');
    if (probe_->afterRead) probe_->afterRead(probe_->calls);
  }

 private:
  const std::shared_ptr<ReaderProbe> probe_;
};

class OriginalParquetReader final : public ScopedObjectVersionReader {
 public:
  explicit OriginalParquetReader(std::string bytes) : bytes_(std::move(bytes)) {}

  void readRange(uint64_t offset, uint64_t count, char* destination,
      const ScopedRangeReadContext& context) const override {
    if (offset > bytes_.size() || count > bytes_.size() - offset ||
        !context.stopped || context.stopped() || !context.beforeCall) {
      throw std::invalid_argument("Original fixture requires an admitted bounded range");
    }
    context.beforeCall();
    std::memcpy(destination, bytes_.data() + offset, count);
  }

 private:
  const std::string bytes_;
};

TEST(ExactSourceReadFileTest, EqualityDecodeBorrowsOnlyTheImmutableReadHandle) {
  const auto fixture = std::filesystem::path(__FILE__).parent_path().parent_path() /
      "delete/fixtures/iceberg-equality-id-41.parquet";
  std::ifstream input(fixture, std::ios::binary);
  std::string bytes((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
  ASSERT_EQ(bytes.size(), 478U);
  auto split = qualifiedOss();
  split.set_length(bytes.size());
  split.mutable_file_detail()->mutable_iceberg()->set_data_file_size_bytes(bytes.size());
  split.mutable_exact_source_revision()->set_size_bytes(bytes.size());
  // Actual ExactSourceReadContract.attach for the checked-in SDK Parquet length.
  split.set_split_id("exact-source-v1:391e07ddc31d12d1d0f22224a897aebd982d5232dcee585210b2f5c625f86e4a");
  auto budget = std::make_shared<TaskObjectReadBudget>(1024 * 1024);
  auto pool = pangrova::test::testLeafPool("exact-equality-decode");
  folly::CancellationSource cancelled;
  ScopedSourceReaderFactory provider = [&](const DataSplit& original, const ObjectStoreExecutionBinding&,
      const std::string& tenant) -> std::unique_ptr<ScopedObjectVersionReader> {
    EXPECT_EQ(tenant, "tenant");
    EXPECT_EQ(original.SerializeAsString(), split.SerializeAsString());
    return std::make_unique<OriginalParquetReader>(bytes);
  };
  auto exact = ExactSourceReadFile::open(task(split, ossAuthority(split)), 0, budget, pool,
      cancelled.getToken(), provider);
  std::string expected;
  pangrova::delete_filter::appendEqualityKey(expected, "41");
  const auto digest = unhex("395011a3bbb29753aae9f77eb44b2242a81e177fab8a5c48fce2fa67d858a9f0");
  // An exact position decoder must reject an exhausted original row budget
  // before it reads even a single byte of the admitted dependency.
  EXPECT_THROW(pangrova::delete_filter::DeleteFileReader::readExactPositions(
      exact, digest, split.opaque_location(), 1, 3, 0), std::invalid_argument);
  EXPECT_EQ(budget->requestedBytes(), 0);
  pangrova::delete_filter::EqualityDeleteKeyBudget bounds(1, expected.size());
  EXPECT_THROW(pangrova::delete_filter::DeleteFileReader::readExactEqualityKeys(
      exact, std::string(32, 'x'), {"id"}, bounds), FileContentError);
  EXPECT_EQ(budget->requestedBytes(), bytes.size());
  EXPECT_EQ(pangrova::delete_filter::DeleteFileReader::readExactEqualityKeys(exact, digest, {"id"}, bounds),
      std::unordered_set<std::string>({expected}));
  EXPECT_GT(budget->requestedBytes(), 2 * bytes.size());
  EXPECT_EQ(budget->activeReads(), 0);
  // The accepted bytes are an equality-delete Parquet, not a positional
  // delete; its missing physical file_path/pos columns cannot become no-ops.
  EXPECT_THROW(pangrova::delete_filter::DeleteFileReader::readExactPositions(
      exact, digest, split.opaque_location(), 1, 3, 1), std::invalid_argument);
  const auto attempted = budget->requestedBytes();
  cancelled.requestCancellation();
  EXPECT_THROW(pangrova::delete_filter::DeleteFileReader::readExactPositions(
      exact, digest, split.opaque_location(), 1, 3, 1), ScopedRangeReadError);
  pangrova::delete_filter::EqualityDeleteKeyBudget unused(1, expected.size());
  EXPECT_THROW(pangrova::delete_filter::DeleteFileReader::readExactEqualityKeys(exact, digest, {"id"}, unused),
      ScopedRangeReadError);
  EXPECT_EQ(budget->requestedBytes(), attempted);
  EXPECT_EQ(budget->activeReads(), 0);
}

TEST(ExactSourceReadFileTest, PrivateLeaseExposesExactIdentityAndRejectsInvalidReadsBeforeIo) {
  auto split = qualified();
  auto storage = authority(split);
  auto budget = std::make_shared<TaskObjectReadBudget>(8);
  auto pool = pangrova::test::testLeafPool("exact-source-read-file");
  folly::CancellationSource cancelled;
  // Opens a real scoped Native provider lease, but not an object or latest
  // metadata. No server is needed for the rejected admissions below.
  int ossOpens = 0;
  ScopedSourceReaderFactory unused = [&](const DataSplit&, const ObjectStoreExecutionBinding&, const std::string&) {
    ++ossOpens;
    return std::unique_ptr<ScopedObjectVersionReader>{};
  };
  auto reader = ExactSourceReadFile::open(task(split, storage), 0, budget, pool, cancelled.getToken(), unused);
  EXPECT_EQ(ossOpens, 0);
  EXPECT_EQ(reader->size(), kSize);
  EXPECT_EQ(reader->getName(), kOriginal);
  EXPECT_FALSE(reader->hasPreadvAsync());
  EXPECT_FALSE(reader->shouldCoalesce());
  EXPECT_EQ(reader->getNaturalReadSize(), kExactReadRangeBytes);
  std::array<char, 9> bytes{};
  EXPECT_THROW(reader->pread(kSize - 1, 2, bytes.data()), std::invalid_argument);
  EXPECT_THROW(reader->pread(0, bytes.size(), bytes.data()), std::runtime_error);
  EXPECT_THROW(reader->pread(0, kExactReadRangeBytes + 1), std::invalid_argument);
  EXPECT_EQ(reader->pread(kSize, 0, nullptr).size(), 0);
  EXPECT_EQ(budget->snapshot().requested_bytes, 0);
  EXPECT_EQ(budget->snapshot().payload_calls, 0);
  EXPECT_EQ(budget->activeReads(), 0);
  cancelled.requestCancellation();
  EXPECT_THROW(reader->pread(0, 1, bytes.data()), std::runtime_error);
  EXPECT_EQ(budget->snapshot().requested_bytes, 0);
  budget->stopAndDrain();
}

TEST(ExactSourceReadFileTest, OfficialPaimonS3GroupOpensEachExactMemberUnderOneTaskOwner) {
  const auto groups = actualPaimonMorGroups();
  const auto multiFile = std::find_if(groups.begin(), groups.end(), [](const auto& group) {
    return group.expected_provider == "s3" && group.expected_members > 1;
  });
  ASSERT_NE(multiFile, groups.end());
  const auto binding = std::make_shared<const ObjectStoreExecutionBinding>(multiFile->binding);
  const auto group = split::ExactPaimonMorReadContext::fromOriginal(
      multiFile->source, binding, binding->tenant_id(), epochMillis() + 30000);
  auto budget = std::make_shared<TaskObjectReadBudget>(8);
  auto pool = pangrova::test::testLeafPool("paimon-exact-mor-read-file");
  folly::CancellationSource cancelled;
  std::vector<std::shared_ptr<ExactSourceReadFile>> readers;
  // Real S3 provider handles are built without contacting the data endpoint.
  // Payload transfer/reopening is measured separately by the actual SDK corpus.
  for (size_t ordinal = 0; ordinal < group->size(); ++ordinal) {
    auto reader = ExactSourceReadFile::openPaimonMorMember(
        *group, ordinal, budget, pool, cancelled.getToken());
    const auto& member = group->member(ordinal);
    EXPECT_EQ(reader->size(), member.size);
    EXPECT_EQ(reader->getName(), member.read_name);
    EXPECT_FALSE(reader->hasPreadvAsync());
    EXPECT_FALSE(reader->shouldCoalesce());
    readers.push_back(std::move(reader));
  }
  EXPECT_EQ(readers.size(), multiFile->expected_members);
  EXPECT_EQ(budget->snapshot().payload_calls, 0);
  EXPECT_EQ(budget->activeReads(), 0);
  readers.clear();
  budget->stopAndDrain();
}

TEST(ExactSourceReadFileTest, NativeAuthorityCannotSubstituteTenantStorageRouteOrProvider) {
  auto split = qualified();
  auto storage = authority(split);
  auto budget = std::make_shared<TaskObjectReadBudget>(8);
  auto pool = pangrova::test::testLeafPool("exact-source-route");
  folly::CancellationSource cancelled;
  const auto originalTask = task(split, storage);
  auto open = [&](const ObjectStoreExecutionBinding& local, const std::string& tenant) {
    auto request = originalTask;
    *request.mutable_worker_local_storage_bindings(0) = local;
    request.mutable_security()->set_tenant_id(tenant);
    return ExactSourceReadFile::open(request, 0, budget, pool, cancelled.getToken());
  };
  EXPECT_THROW(open(storage, "other"), std::invalid_argument);
  auto changed = storage;
  changed.mutable_s3()->set_region("other-region");
  EXPECT_THROW(open(changed, "tenant"), std::invalid_argument);
  changed = storage;
  changed.mutable_s3()->set_path_style_access(false);
  EXPECT_THROW(open(changed, "tenant"), std::invalid_argument);
  changed = storage;
  changed.set_warehouse_uri("s3://bucket/other");
  EXPECT_THROW(open(changed, "tenant"), std::invalid_argument);
  changed = storage;
  changed.mutable_oss();
  EXPECT_THROW(open(changed, "tenant"), std::invalid_argument);
  EXPECT_EQ(budget->snapshot().payload_calls, 0);
  EXPECT_EQ(budget->snapshot().metadata_calls, 0);
  EXPECT_EQ(budget->activeReads(), 0);
}

TEST(ExactSourceReadFileTest, OssExactReadRequiresItsLocalCapabilityAndOneOriginalTaskOwner) {
  const auto split = qualifiedOss();
  const auto storage = ossAuthority(split);
  auto request = task(split, storage);
  auto budget = std::make_shared<TaskObjectReadBudget>(8);
  auto pool = pangrova::test::testLeafPool("exact-oss-source-read");
  folly::CancellationSource cancelled;
  unsigned opens = 0;
  auto probe = std::make_shared<ReaderProbe>();
  ScopedSourceReaderFactory provider = [&](const DataSplit& original, const ObjectStoreExecutionBinding& selected,
      const std::string& tenant) -> std::unique_ptr<ScopedObjectVersionReader> {
    ++opens;
    EXPECT_EQ(original.SerializeAsString(), split.SerializeAsString());
    EXPECT_EQ(selected.SerializeAsString(), storage.SerializeAsString());
    EXPECT_EQ(tenant, "tenant");
    EXPECT_EQ(budget->activeReads(), 1);
    return std::make_unique<ProbeReader>(probe);
  };

#ifdef PANGROVA_LINK_OSS_READER
  // The explicit linked test build opens the original OSS owner locally.
  // No provider request occurs until a bounded read is issued.
  {
    auto linked = ExactSourceReadFile::open(request, 0, budget, pool, cancelled.getToken());
    EXPECT_EQ(linked->size(), split.exact_source_revision().size_bytes());
    EXPECT_EQ(linked->getName(), kOssOriginal);
    EXPECT_FALSE(linked->hasPreadvAsync());
    EXPECT_EQ(budget->snapshot().payload_calls, 0);
    EXPECT_EQ(budget->activeReads(), 0);
  }
#else
  // No default OSS installation and no implicit S3 or Lance fallback.
  EXPECT_THROW(ExactSourceReadFile::open(request, 0, budget, pool, cancelled.getToken()), std::invalid_argument);
#endif
  auto duplicate = request;
  *duplicate.add_worker_local_storage_bindings() = storage;
  EXPECT_THROW(ExactSourceReadFile::open(duplicate, 0, budget, pool, cancelled.getToken(), provider),
      std::invalid_argument);
  auto expired = request;
  expired.set_deadline_epoch_ms(1);
  EXPECT_THROW(ExactSourceReadFile::open(expired, 0, budget, pool, cancelled.getToken(), provider),
      std::invalid_argument);
  auto expiredBudget = std::make_shared<TaskObjectReadBudget>(8);
  EXPECT_THROW(ExactSourceReadFile::open(expired, 0, expiredBudget, pool, cancelled.getToken(), provider),
      ScopedRangeReadError);
  EXPECT_THROW(ExactSourceReadFile::open(request, 0, expiredBudget, pool, cancelled.getToken(), provider),
      std::invalid_argument);
  EXPECT_EQ(expiredBudget->activeReads(), 0);
  EXPECT_EQ(opens, 0);
  EXPECT_EQ(budget->snapshot().requested_bytes, 0);
  EXPECT_EQ(budget->activeReads(), 0);

  ScopedSourceReaderFactory unavailable =
      [](const DataSplit&, const ObjectStoreExecutionBinding&, const std::string&) {
        return std::unique_ptr<ScopedObjectVersionReader>{};
      };
  EXPECT_THROW(ExactSourceReadFile::open(request, 0, budget, pool, cancelled.getToken(), unavailable),
      std::invalid_argument);
  folly::CancellationSource cancelledOpening;
  auto rejectedProbe = std::make_shared<ReaderProbe>();
  ScopedSourceReaderFactory interrupted = [&](const DataSplit&, const ObjectStoreExecutionBinding&,
      const std::string&) -> std::unique_ptr<ScopedObjectVersionReader> {
    EXPECT_EQ(budget->activeReads(), 1);
    cancelledOpening.requestCancellation();
    return std::make_unique<ProbeReader>(rejectedProbe);
  };
  EXPECT_THROW(ExactSourceReadFile::open(request, 0, budget, pool, cancelledOpening.getToken(), interrupted),
      ScopedRangeReadError);
  EXPECT_TRUE(rejectedProbe->destroyed);
  EXPECT_EQ(budget->activeReads(), 0);
  EXPECT_EQ(budget->snapshot().requested_bytes, 0);

  auto reader = ExactSourceReadFile::open(request, 0, budget, pool, cancelled.getToken(), provider);
  EXPECT_EQ(opens, 1);
  EXPECT_EQ(reader->size(), kSize);
  EXPECT_EQ(reader->getName(), kOssOriginal);
  EXPECT_EQ(reader->pread(0, 4), "rrrr");
  EXPECT_EQ(probe->calls, 1);
  EXPECT_EQ(probe->bytes, 4);
  EXPECT_LE(probe->until, ScopedRangeReadContext::Clock::now() + std::chrono::seconds(30));
  auto counts = budget->snapshot();
  EXPECT_EQ(counts.requested_bytes, 4);
  EXPECT_EQ(counts.returned_bytes, 4);
  EXPECT_EQ(counts.metadata_calls, 0);
  EXPECT_EQ(counts.payload_calls, 1);
  EXPECT_EQ(budget->activeReads(), 0);
  cancelled.requestCancellation();
  EXPECT_THROW(reader->pread(4, 1), ScopedRangeReadError);
  EXPECT_EQ(probe->calls, 1);
  EXPECT_EQ(budget->snapshot().requested_bytes, 4);
  reader.reset();
  EXPECT_TRUE(probe->destroyed);
  budget->stopAndDrain();
}

TEST(ExactSourceReadFileTest, ExactBorrowedAdjacentReadsJoinWithoutFetchingSkippedBytes) {
  const auto split = qualifiedOss();
  auto budget = std::make_shared<TaskObjectReadBudget>(8);
  auto pool = pangrova::test::testLeafPool("exact-borrowed-adjacent");
  folly::CancellationSource cancelled;
  auto probe = std::make_shared<ReaderProbe>();
  ScopedSourceReaderFactory provider = [&](const DataSplit&, const ObjectStoreExecutionBinding&,
      const std::string&) -> std::unique_ptr<ScopedObjectVersionReader> {
    return std::make_unique<ProbeReader>(probe);
  };
  auto reader = ExactSourceReadFile::open(task(split, ossAuthority(split)), 0, budget, pool,
      cancelled.getToken(), provider);
  std::array<char, 2> first{}, last{};
  std::array<char, 3> second{};
  std::array<char, 1> third{};
  const std::vector<folly::Range<char*>> ranges{{first.data(), first.size()}, {second.data(), second.size()},
      {nullptr, 5}, {third.data(), third.size()}, {last.data(), last.size()}};
  EXPECT_EQ(reader->preadv(0, ranges), 13);
  EXPECT_EQ(std::string(first.data(), first.size()), "rr");
  EXPECT_EQ(std::string(second.data(), second.size()), "rrr");
  EXPECT_EQ(std::string(third.data(), third.size()), "r");
  EXPECT_EQ(std::string(last.data(), last.size()), "rr");
  EXPECT_EQ(probe->calls, 2);
  EXPECT_EQ(probe->bytes, 8);
  const auto counts = budget->snapshot();
  EXPECT_EQ(counts.requested_bytes, 8);
  EXPECT_EQ(counts.returned_bytes, 8);
  EXPECT_EQ(counts.payload_calls, 2);
  EXPECT_EQ(budget->activeReads(), 0);
  reader.reset();
  EXPECT_TRUE(probe->destroyed);
  budget->stopAndDrain();
}

TEST(ExactSourceReadFileTest, ExactBorrowedDecoderWindowUsesOriginalTaskPoolAndBoundedCalls) {
  const auto split = qualifiedOss();
  constexpr uint64_t length = kExactReadRangeBytes + 137;
  auto budget = std::make_shared<TaskObjectReadBudget>(length);
  auto root = pangrova::test::testRootPool("exact-decoder-window-root");
  auto pool = root->addLeafChild("exact-decoder-window");
  folly::CancellationSource cancelled;
  auto probe = std::make_shared<ReaderProbe>();
  ScopedSourceReaderFactory provider = [&](const DataSplit&, const ObjectStoreExecutionBinding&,
      const std::string&) -> std::unique_ptr<ScopedObjectVersionReader> {
    return std::make_unique<ProbeReader>(probe);
  };
  auto reader = ExactSourceReadFile::open(task(split, ossAuthority(split)), 0, budget, pool,
      cancelled.getToken(), provider);
  {
    TaskReadBuffer window(pool, length);
    const auto bytes = reader->pread(0, length, window.data());
    ASSERT_EQ(bytes.size(), length);
    EXPECT_EQ(bytes.data(), window.data());
    EXPECT_TRUE(std::all_of(bytes.begin(), bytes.end(), [](char byte) { return byte == 'r'; }));
    EXPECT_GE(pool->usedBytes(), static_cast<int64_t>(length));
  }
  EXPECT_EQ(pool->usedBytes(), 0);
  EXPECT_EQ(root->usedBytes(), 0);
  EXPECT_EQ(probe->calls, 2);
  EXPECT_EQ(probe->bytes, length);
  const auto counts = budget->snapshot();
  EXPECT_EQ(counts.requested_bytes, length);
  EXPECT_EQ(counts.returned_bytes, length);
  EXPECT_EQ(counts.payload_calls, 2);
  EXPECT_EQ(budget->activeReads(), 0);
  reader.reset();
  EXPECT_TRUE(probe->destroyed);
  budget->stopAndDrain();
}

TEST(ExactSourceReadFileTest, ExactOwnedRegionsJoinOnlyAdjacentSlicesInOriginalOrder) {
  const auto split = qualifiedOss();
  auto budget = std::make_shared<TaskObjectReadBudget>(10);
  auto pool = pangrova::test::testLeafPool("exact-owned-adjacent");
  folly::CancellationSource cancelled;
  ScopedSourceReaderFactory provider = [](const DataSplit&, const ObjectStoreExecutionBinding&,
      const std::string&) -> std::unique_ptr<ScopedObjectVersionReader> {
    return std::make_unique<OriginalParquetReader>("abcdefghijkl");
  };
  auto reader = ExactSourceReadFile::open(task(split, ossAuthority(split)), 0, budget, pool,
      cancelled.getToken(), provider);
  // A gap, an overlap and a backward seek separate four provider reads.
  const std::array<facebook::velox::common::Region, 7> regions{{
      {4, 2}, {6, 2}, {8, 0}, {10, 2}, {11, 1}, {0, 1}, {1, 2}}};
  const std::array<std::string_view, 7> expected{{"ef", "gh", "", "kl", "l", "a", "bc"}};
  std::array<folly::IOBuf, 7> output;
  const auto read = [&] {
    return reader->preadv(folly::Range(regions.data(), regions.size()),
        folly::Range(output.data(), output.size()));
  };
  EXPECT_EQ(read(), 10);
  EXPECT_THROW(read(), ObjectReadRejected);
  for (size_t i = 0; i < output.size(); ++i) {
    ASSERT_EQ(output[i].length(), expected[i].size());
    EXPECT_FALSE(output[i].isChained());
    if (expected[i].empty()) continue;
    EXPECT_FALSE(output[i].isShared());
    EXPECT_EQ(std::string_view(reinterpret_cast<const char*>(output[i].data()), output[i].length()), expected[i]);
  }
  const auto counts = budget->snapshot();
  EXPECT_EQ(counts.requested_bytes, 10);
  EXPECT_EQ(counts.returned_bytes, 10);
  EXPECT_EQ(counts.payload_calls, 4);
  EXPECT_EQ(counts.failed_calls, 0);
  EXPECT_EQ(budget->activeReads(), 0);
}

TEST(ExactSourceReadFileTest, FailedOrCancelledOwnedWindowNeverPublishesPartialOutputs) {
  const auto split = qualifiedOss();
  auto pool = pangrova::test::testLeafPool("exact-owned-failed");
  const std::array<facebook::velox::common::Region, 5> regions{{
      {0, 2}, {2, 2}, {8, 1}, {9, 1}, {12, 1}}};
  for (bool cancel : {false, true}) {
    auto budget = std::make_shared<TaskObjectReadBudget>(7);
    auto probe = std::make_shared<ReaderProbe>();
    folly::CancellationSource cancelled;
    probe->afterRead = [&](unsigned calls) {
      if (calls != 2) return;
      if (!cancel) throw ScopedRangeReadError(RangeStatus::RESPONSE);
      cancelled.requestCancellation();
    };
    ScopedSourceReaderFactory provider = [&](const DataSplit&, const ObjectStoreExecutionBinding&,
        const std::string&) -> std::unique_ptr<ScopedObjectVersionReader> {
      return std::make_unique<ProbeReader>(probe);
    };
    auto reader = ExactSourceReadFile::open(task(split, ossAuthority(split)), 0, budget, pool,
        cancelled.getToken(), provider);
    std::array<folly::IOBuf, 5> output;
    for (auto& buffer : output) buffer = std::move(*folly::IOBuf::copyBuffer("x", 1));
    EXPECT_THROW(reader->preadv(folly::Range(regions.data(), regions.size()),
        folly::Range(output.data(), output.size())), ScopedRangeReadError);
    for (const auto& buffer : output) {
      ASSERT_EQ(buffer.length(), 1);
      EXPECT_EQ(buffer.data()[0], 'x');
    }
    EXPECT_EQ(probe->calls, 2);
    const auto counts = budget->snapshot();
    EXPECT_EQ(counts.requested_bytes, 7);
    EXPECT_EQ(counts.returned_bytes, cancel ? 6 : 4);
    EXPECT_EQ(counts.payload_calls, 2);
    EXPECT_EQ(counts.failed_calls, cancel ? 0 : 1);
    EXPECT_EQ(budget->activeReads(), 0);
    EXPECT_EQ(pool->usedBytes(), 0);
  }
}

TEST(ExactSourceReadFileTest, ExactOwnedRegionsRetainOneContiguousTaskPoolAllocationPerRegion) {
  const auto split = qualifiedOss();
  constexpr uint64_t length = kExactReadRangeBytes + 137;
  auto budget = std::make_shared<TaskObjectReadBudget>(length + 3);
  auto root = pangrova::test::testRootPool("exact-owned-regions-root");
  auto pool = root->addLeafChild("exact-owned-regions");
  folly::CancellationSource cancelled;
  auto probe = std::make_shared<ReaderProbe>();
  ScopedSourceReaderFactory provider = [&](const DataSplit&, const ObjectStoreExecutionBinding&,
      const std::string&) -> std::unique_ptr<ScopedObjectVersionReader> {
    return std::make_unique<ProbeReader>(probe);
  };
  auto reader = ExactSourceReadFile::open(task(split, ossAuthority(split)), 0, budget, pool,
      cancelled.getToken(), provider);
  const std::array<facebook::velox::common::Region, 3> regions{{{0, length}, {length, 0}, {length + 100, 3}}};
  std::array<folly::IOBuf, 3> output;
  EXPECT_EQ(reader->preadv(folly::Range(regions.data(), regions.size()),
      folly::Range(output.data(), output.size())), length + 3);
  EXPECT_FALSE(output[0].isChained());
  ASSERT_EQ(output[0].length(), length);
  EXPECT_TRUE(std::all_of(output[0].data(), output[0].data() + length, [](uint8_t byte) { return byte == 'r'; }));
  EXPECT_EQ(output[1].length(), 0);
  EXPECT_EQ(std::string(reinterpret_cast<const char*>(output[2].data()), output[2].length()), "rrr");
  EXPECT_EQ(probe->calls, 3);
  EXPECT_EQ(probe->bytes, length + 3);
  const auto counts = budget->snapshot();
  EXPECT_EQ(counts.requested_bytes, length + 3);
  EXPECT_EQ(counts.returned_bytes, length + 3);
  EXPECT_EQ(counts.payload_calls, 3);
  EXPECT_EQ(counts.failed_calls, 0);
  EXPECT_EQ(budget->activeReads(), 0);
  auto retained = output[0].clone();
  EXPECT_EQ(retained->data(), output[0].data());
  output[0] = folly::IOBuf();
  output[2] = folly::IOBuf();
  reader.reset();
  EXPECT_TRUE(probe->destroyed);
  EXPECT_GE(pool->usedBytes(), static_cast<int64_t>(length));
  EXPECT_EQ(retained->data()[length - 1], 'r');
  retained.reset();
  EXPECT_EQ(pool->usedBytes(), 0);
  EXPECT_EQ(root->usedBytes(), 0);
  budget->stopAndDrain();
}

}  // namespace
}  // namespace pangrova::resource::test
