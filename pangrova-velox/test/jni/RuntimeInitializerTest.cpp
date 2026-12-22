// Tests for RuntimeInitializer — native runtime lifecycle management.
//
// Validates config parsing, runtime initialization (VeloxMemoryGovernor,
// AsyncDataCache, UDF registry), idempotency, and shutdown cleanup.
// All tests run without a real JVM — they exercise the C++ runtime only.

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <stdexcept>
#include <vector>

#include <folly/String.h>

#include "engine/resource/ExactParquetRangeCache.h"
#include "engine/resource/WorkerCacheDirectory.h"
#include "engine/resource/ExactSourceIdentityFixture.h"
#include "engine/split/CopyFileCache.h"
#include "jni/RuntimeInitializer.h"
#include "pangrova/protocol/v2/runtime.pb.h"
#include "engine/velox/connector/PangrovaVeloxConnector.h"
#include "velox/common/caching/AsyncDataCache.h"
#include "velox/common/caching/FileIds.h"
#include "velox/common/memory/Memory.h"
#include "velox/vector/DecodedVector.h"

namespace pangrova::jni::test {

namespace {

class RuntimeInitializerTest : public ::testing::Test {
 protected:
  void enableTestArtifactCache(NativeRuntimeConfig& config) {
    auto path = (std::filesystem::temp_directory_path() /
                 "pangrova-runtime-artifact-cache-XXXXXX").string();
    if (!::mkdtemp(path.data())) {
      throw std::runtime_error("Cannot create owned runtime artifact cache directory");
    }
    artifact_cache_path_ = std::move(path);
    config.cache_enabled = true;
    config.artifact_cache_path = artifact_cache_path_;
    config.artifact_cache_bytes = 64 * 1024 * 1024;
    config.artifact_index_memory_bytes = 16 * 1024 * 1024;
  }

  void TearDown() override {
    shutdownVeloxRuntime();
    if (!artifact_cache_path_.empty()) {
      std::error_code error;
      std::filesystem::remove_all(artifact_cache_path_, error);
      EXPECT_FALSE(error) << error.message();
    }
  }

 private:
  std::string artifact_cache_path_;
};

// --- Config parsing ---

TEST_F(RuntimeInitializerTest, EmptyConfigReturnsDefaults) {
  auto config = parseNativeConfig({});
  EXPECT_EQ(config.max_memory_bytes, 8L * 1024 * 1024 * 1024);
  EXPECT_EQ(config.io_thread_count, 4);
  EXPECT_FALSE(config.cache_enabled);
  EXPECT_EQ(config.ssd_cache_bytes, 0);
  EXPECT_EQ(config.ssd_shards, 4);
  EXPECT_EQ(config.checkpoint_interval_bytes, 64L * 1024 * 1024);
}

TEST_F(RuntimeInitializerTest, OmittedSsdConfigCannotGrantDiskCapacity) {
  pangrova::protocol::v2::RuntimeInitConfig proto;
  proto.set_io_thread_count(7);
  const auto bytes = proto.SerializeAsString();
  auto config = parseNativeConfig(std::vector<uint8_t>(bytes.begin(), bytes.end()));
  EXPECT_FALSE(config.cache_enabled);
  EXPECT_EQ(config.ssd_cache_bytes, 0);
  EXPECT_EQ(config.ssd_shards, 0);
  EXPECT_EQ(config.checkpoint_interval_bytes, 0);
}

TEST_F(RuntimeInitializerTest, DeclaredSsdCapacityShardsAndCheckpointArePreserved) {
  pangrova::protocol::v2::RuntimeInitConfig proto;
  proto.set_cache_enabled(true);
  proto.set_ssd_cache_bytes(1024L * 1024 * 1024);
  proto.set_ssd_cache_path("/tmp/pangrova-data-cache");
  proto.set_ssd_shards(16);
  proto.set_checkpoint_interval_bytes(2L * 1024 * 1024 * 1024);
  proto.set_artifact_cache_path("/tmp/pangrova-artifact-cache");
  proto.set_artifact_cache_bytes(64L * 1024 * 1024);
  proto.set_artifact_tenant_bytes(8L * 1024 * 1024);
  proto.set_artifact_index_memory_bytes(16L * 1024 * 1024);
  const auto bytes = proto.SerializeAsString();
  auto config = parseNativeConfig(std::vector<uint8_t>(bytes.begin(), bytes.end()));
  EXPECT_TRUE(config.cache_enabled);
  EXPECT_EQ(config.ssd_cache_bytes, 1024L * 1024 * 1024);
  EXPECT_EQ(config.ssd_cache_path, "/tmp/pangrova-data-cache");
  EXPECT_EQ(config.artifact_tenant_bytes, 8L * 1024 * 1024);
  EXPECT_EQ(config.ssd_shards, 16);
  EXPECT_EQ(config.checkpoint_interval_bytes, 2L * 1024 * 1024 * 1024);
}

TEST_F(RuntimeInitializerTest, RejectsSsdGrantsThatWouldExpandOrSilentlyDisableTheCache) {
  pangrova::protocol::v2::RuntimeInitConfig proto;
  proto.set_cache_enabled(true);
  proto.set_artifact_cache_path("/tmp/artifacts");
  proto.set_artifact_cache_bytes(32);
  proto.set_artifact_index_memory_bytes(16);
  proto.set_ssd_cache_path("/tmp/pages");
  proto.set_ssd_cache_bytes(128LL << 20);
  auto parse = [&] {
    const auto bytes = proto.SerializeAsString();
    return parseNativeConfig(std::vector<uint8_t>(bytes.begin(), bytes.end()));
  };
  EXPECT_THROW(parse(), std::invalid_argument);
  proto.set_ssd_shards(2);
  EXPECT_EQ(parse().ssd_cache_bytes, 128LL << 20);
  proto.set_ssd_cache_bytes((128LL << 20) - 1);
  EXPECT_THROW(parse(), std::invalid_argument);
  proto.set_ssd_cache_bytes(128LL << 20);
  proto.set_checkpoint_interval_bytes(1);
  EXPECT_THROW(parse(), std::invalid_argument);
  proto.set_checkpoint_interval_bytes(0);
  for (const auto* path : {"", "relative", "/dev/null"}) {
    proto.set_ssd_cache_path(path);
    EXPECT_THROW(parse(), std::invalid_argument);
  }
}

TEST_F(RuntimeInitializerTest, RejectsInvalidTenantArtifactBudget) {
  pangrova::protocol::v2::RuntimeInitConfig proto;
  proto.set_artifact_cache_bytes(128);
  for (auto invalid : {-1, 129}) {
    proto.set_artifact_tenant_bytes(invalid);
    const auto bytes = proto.SerializeAsString();
    EXPECT_THROW(parseNativeConfig(std::vector<uint8_t>(bytes.begin(), bytes.end())),
        std::invalid_argument);
  }
}

TEST_F(RuntimeInitializerTest, DeclaredRamOnlyCacheDoesNotCreateDataSsdCache) {
  NativeRuntimeConfig owner;
  enableTestArtifactCache(owner);
  pangrova::protocol::v2::RuntimeInitConfig proto;
  proto.set_cache_enabled(true);
  proto.set_ram_cache_bytes(64L * 1024 * 1024);
  proto.set_ssd_cache_bytes(0);
  proto.set_ssd_cache_path("/dev/null");
  proto.set_ssd_shards(4);
  proto.set_checkpoint_interval_bytes(0);
  proto.set_artifact_cache_path(owner.artifact_cache_path);
  proto.set_artifact_cache_bytes(owner.artifact_cache_bytes);
  proto.set_artifact_index_memory_bytes(owner.artifact_index_memory_bytes);
  const auto bytes = proto.SerializeAsString();
  auto config = parseNativeConfig(std::vector<uint8_t>(bytes.begin(), bytes.end()));
  EXPECT_TRUE(config.cache_enabled);
  EXPECT_EQ(config.ssd_cache_bytes, 0);
  EXPECT_EQ(config.ssd_shards, 4);
  EXPECT_EQ(config.checkpoint_interval_bytes, 0);
  initializeVeloxRuntime(config);
  ASSERT_NE(globalAsyncDataCache(), nullptr);
  EXPECT_EQ(globalAsyncDataCache()->ssdCache(), nullptr);
}

TEST_F(RuntimeInitializerTest, DeclaredSsdCacheCanDisableCheckpointing) {
  pangrova::protocol::v2::RuntimeInitConfig proto;
  proto.set_ssd_cache_bytes(1024L * 1024 * 1024);
  proto.set_ssd_cache_path("/tmp/pangrova-data-cache");
  proto.set_ssd_shards(8);
  proto.set_checkpoint_interval_bytes(0);
  const auto bytes = proto.SerializeAsString();
  auto config = parseNativeConfig(std::vector<uint8_t>(bytes.begin(), bytes.end()));
  EXPECT_EQ(config.ssd_cache_bytes, 1024L * 1024 * 1024);
  EXPECT_EQ(config.ssd_shards, 8);
  EXPECT_EQ(config.checkpoint_interval_bytes, 0);
}

TEST_F(RuntimeInitializerTest, GarbageConfigIsRejected) {
  std::vector<uint8_t> garbage = {0xFF, 0xFE, 0xFD};
  EXPECT_THROW(parseNativeConfig(garbage), std::invalid_argument);
}

TEST_F(RuntimeInitializerTest, ParsesCanonicalV2RuntimeConfig) {
  pangrova::protocol::v2::RuntimeInitConfig proto;
  proto.set_max_memory_bytes(1024);
  proto.set_io_thread_count(7);
  proto.set_spill_enabled(true);
  proto.set_spill_directory("/tmp/pangrova-spill-test");
  proto.set_shuffle_retention_bytes(16 * 1024 * 1024);
  proto.set_shuffle_transit_bytes(16 * 1024 * 1024);
  proto.set_shuffle_spill_bytes(1024 * 1024 * 1024);
  proto.set_shuffle_spill_files(256);
  proto.set_shuffle_spill_directory("/var/lib/pangrova/shuffle");
  const auto bytes = proto.SerializeAsString();

  auto config = parseNativeConfig(
      std::vector<uint8_t>(bytes.begin(), bytes.end()));

  EXPECT_EQ(config.max_memory_bytes, 1024);
  EXPECT_EQ(config.io_thread_count, 7);
  EXPECT_TRUE(config.spill_enabled);
  EXPECT_EQ(config.spill_directory, "/tmp/pangrova-spill-test");
  EXPECT_EQ(config.shuffle_retention_bytes, 16u * 1024 * 1024);
  EXPECT_EQ(config.shuffle_transit_bytes, 16u * 1024 * 1024);
  EXPECT_EQ(config.shuffle_spill_bytes, 1024u * 1024 * 1024);
  EXPECT_EQ(config.shuffle_spill_files, 256u);
  EXPECT_EQ(config.shuffle_spill_directory, "/var/lib/pangrova/shuffle");
}

TEST_F(RuntimeInitializerTest, PartialTransportTlsConfigIsRejected) {
  pangrova::protocol::v2::RuntimeInitConfig proto;
  auto* security = proto.mutable_transport_security();
  security->set_tls_enabled(true);
  security->set_certificate_chain_path("cert.pem");
  const auto bytes = proto.SerializeAsString();

  EXPECT_THROW(
      parseNativeConfig(std::vector<uint8_t>(bytes.begin(), bytes.end())),
      std::invalid_argument);
}

TEST_F(RuntimeInitializerTest, CompleteTransportTlsConfigIsPreserved) {
  pangrova::protocol::v2::RuntimeInitConfig proto;
  auto* security = proto.mutable_transport_security();
  security->set_tls_enabled(true);
  security->set_certificate_chain_path("cert.pem");
  security->set_private_key_path("key.pem");
  security->set_root_ca_path("ca.pem");
  security->set_tls_identity("worker-1.internal");
  const auto bytes = proto.SerializeAsString();

  auto config = parseNativeConfig(
      std::vector<uint8_t>(bytes.begin(), bytes.end()));

  EXPECT_TRUE(config.transport_tls_enabled);
  EXPECT_EQ(config.transport_tls_certificate_chain_path, "cert.pem");
  EXPECT_EQ(config.transport_tls_private_key_path, "key.pem");
  EXPECT_EQ(config.transport_tls_root_ca_path, "ca.pem");
  EXPECT_EQ(config.transport_tls_identity, "worker-1.internal");
}

// --- Runtime initialization ---

TEST_F(RuntimeInitializerTest, InitCreatesMemoryBridge) {
  NativeRuntimeConfig config;
  initializeVeloxRuntime(config);

  EXPECT_NE(globalVeloxMemoryGovernor(), nullptr);
}

TEST_F(RuntimeInitializerTest, CacheDisabledByDefault) {
  NativeRuntimeConfig config;
  initializeVeloxRuntime(config);

  // AsyncDataCache is null when cache is disabled.
  EXPECT_EQ(globalAsyncDataCache(), nullptr);
}

TEST_F(RuntimeInitializerTest, CacheEnabledCreatesAsyncDataCache) {
  NativeRuntimeConfig config;
  enableTestArtifactCache(config);
  initializeVeloxRuntime(config);

  EXPECT_NE(globalAsyncDataCache(), nullptr);
}

TEST_F(RuntimeInitializerTest, CachedPhysicalFilesRetainDistinctLiveIdentifiersAndValues) {
  using namespace facebook::velox;
  NativeRuntimeConfig config;
  enableTestArtifactCache(config);
  config.max_memory_bytes = 1024L * 1024 * 1024;
  initializeVeloxRuntime(config);
  auto root = facebook::velox::memory::MemoryManager::getInstance()->addRootPool("cached-file-test");
  auto pool = root->addLeafChild("scan");
  const auto type = ROW({"value"}, {BIGINT()});
  const auto materialization = [&](const std::string& name) {
    const auto directory = config.artifact_cache_path + "/copy-scan-" + name;
    std::filesystem::create_directory(directory);
    return directory + "/source.parquet";
  };
  const auto first = materialization("first");
  const auto second = materialization("second");
  // Apache Parquet 1.17.1 ExampleParquetWriter; required int64 value,
  // UNCOMPRESSED, rows {11,13,17} and {101,103,107}. These are actual SDK
  // files, not a second format encoder or a simulated reader.
  auto write = [](const std::string& path, const std::string& hex) {
    const auto bytes = folly::unhexlify<std::string>(hex);
    std::ofstream output(path, std::ios::binary);
    output.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    output.close();
    ASSERT_TRUE(output);
  };
  write(first,
      "5041523115001530153015cbceb6f70d1c150615001508150800000b000000000000000d000000000000001100000000000000"
      "1911021918080b000000000000001918081100000000000000150219160000191c1608155e160000001502192c480b63616368"
      "65645f66696c6515020015042500180576616c7565001606191c191c26001c15041925080019180576616c756515001606165e"
      "165e26083c1808110000000000000018080b0000000000000016002808110000000000000018080b0000000000000000191c"
      "150015001502003c000016a40115141666153e00165e16062608165e140000191c18117772697465722e6d6f64656c2e6e616d"
      "6518076578616d706c6500184a706172717565742d6d722076657273696f6e20312e31372e3120286275696c64203738613864"
      "333233306562343736396462393364653566326632653138333633633034636165383129191c1c000000ff00000050415231");
  write(second,
      "5041523115001530153015ef8df0d2041c15061500150815080000650000000000000067000000000000006b00000000000000"
      "19110219180865000000000000001918086b00000000000000150219160000191c1608155e160000001502192c480b63616368"
      "65645f66696c6515020015042500180576616c7565001606191c191c26001c15041925080019180576616c756515001606165e"
      "165e26083c18086b0000000000000018086500000000000000160028086b000000000000001808650000000000000000191c"
      "150015001502003c000016a40115141666153e00165e16062608165e140000191c18117772697465722e6d6f64656c2e6e616d"
      "6518076578616d706c6500184a706172717565742d6d722076657273696f6e20312e31372e3120286275696c64203738613864"
      "333233306562343736396462393364653566326632653138333633633034636165383129191c1c000000ff00000050415231");
  using Budget = pangrova::resource::TaskObjectReadBudget;
  using Source = pangrova::velox::PangrovaVeloxDataSource;
  using Split = pangrova::split::SplitConfig;
  using pangrova::split::copyFileCacheIds;
  using pangrova::split::copyFileCacheScope;
  const std::string tenant = "tenant-a";
  const std::string authority(32, 'a');
  auto input = [&](const std::string& path, const std::string& original) {
    std::ifstream file(path, std::ios::binary);
    std::array<char, 256> scratch;
    const auto contents = pangrova::resource::inspectFileContent(file, scratch);
    Split split;
    split.connector_id = "copy";
    split.table_name = "copy-source";
    split.data_object_id = original;
    split.source_snapshot = "frozen-version";
    split.file_path = path;
    split.file_format = pangrova::split::FileFormatType::PARQUET;
    split.file_system_config = copyFileCacheScope(tenant, authority);
    split.expected_file_sha256 = contents.sha256;
    split.length = static_cast<int64_t>(contents.size);
    return split;
  };
  auto admitted = [](const Split& split) {
    return std::make_shared<pangrova::velox::PangrovaConnectorSplit>(split.connector_id, split);
  };
  auto scan = [&](const Split& split, const std::vector<int64_t>& expected, const std::string& owner) {
    Source source(pool.get(), type, type);
    auto budget = std::make_shared<Budget>(1024 * 1024, owner);
    source.setReadBudget(budget);
    source.addSplit(admitted(split));
    auto ids = copyFileCacheIds(split, owner);
    if (!split.expected_file_sha256.empty()) {
      ASSERT_TRUE(ids.has_value());
      ASSERT_NE(fileIds().id(ids->file), StringIdMap::kNoId);
      ASSERT_NE(fileIds().id(ids->group), StringIdMap::kNoId);
      EXPECT_NE(fileIds().id(ids->file), fileIds().id(ids->group));
      EXPECT_GE(budget->completedReturnedBytes(), static_cast<uint64_t>(split.length));
    } else {
      EXPECT_FALSE(ids.has_value());
      EXPECT_EQ(fileIds().id(split.file_path), StringIdMap::kNoId);
    }
    std::vector<int64_t> actual;
    ContinueFuture future;
    while (true) {
      auto batch = source.next(16, future);
      if (!batch.has_value()) {
        ASSERT_TRUE(future.valid());
        std::move(future).get();
        continue;
      }
      if (!*batch) break;
      DecodedVector values(*(*batch)->childAt(0));
      for (vector_size_t row = 0; row < (*batch)->size(); ++row) {
        ASSERT_FALSE(values.isNullAt(row));
        actual.push_back(values.valueAt<int64_t>(row));
      }
    }
    EXPECT_EQ(actual, expected);
  };
  const auto a = input(first, "s3://source/first.parquet");
  const auto b = input(second, "s3://source/second.parquet");
  const auto aIds = copyFileCacheIds(a, tenant).value();
  const auto bIds = copyFileCacheIds(b, tenant).value();
  scan(a, {11, 13, 17}, tenant);
  scan(b, {101, 103, 107}, tenant);
  EXPECT_NE(fileIds().id(aIds.file), fileIds().id(bIds.file));
  const auto hits = globalAsyncDataCache()->refreshStats().numHit;
  scan(a, {11, 13, 17}, tenant);
  scan(b, {101, 103, 107}, tenant);
  EXPECT_GT(globalAsyncDataCache()->refreshStats().numHit, hits);

  // A new private file for the same authorized input can reuse the original pages.
  auto rematerialized = a;
  rematerialized.file_path = materialization("again");
  std::filesystem::copy_file(first, rematerialized.file_path);
  const auto before = globalAsyncDataCache()->refreshStats().numHit;
  scan(rematerialized, {11, 13, 17}, tenant);
  EXPECT_GT(globalAsyncDataCache()->refreshStats().numHit, before);

  auto other = a;
  other.file_system_config = copyFileCacheScope("tenant-b", authority);
  EXPECT_FALSE(copyFileCacheIds(other, tenant));
  const auto otherIds = copyFileCacheIds(other, "tenant-b").value();
  EXPECT_NE(aIds.group, otherIds.group);
  EXPECT_NE(aIds.file, otherIds.file);
  scan(other, {11, 13, 17}, "tenant-b");
  other.file_system_config = copyFileCacheScope(tenant, std::string(32, 'b'));
  EXPECT_NE(aIds.file, copyFileCacheIds(other, tenant)->file);
  EXPECT_NE(aIds.group, copyFileCacheIds(other, tenant)->group);
  scan(other, {11, 13, 17}, tenant);
  other = a;
  other.source_snapshot += ":other";
  EXPECT_NE(aIds.file, copyFileCacheIds(other, tenant)->file);
  other = a;
  other.data_object_id = b.data_object_id;
  EXPECT_NE(aIds.file, copyFileCacheIds(other, tenant)->file);
  EXPECT_FALSE(copyFileCacheIds(a, ""));

  // A warm cached page cannot replace the new task's digest check, grant or cancellation.
  {
    Source denied(pool.get(), type, type);
    denied.setReadBudget(std::make_shared<Budget>(a.length - 1, tenant));
    EXPECT_THROW(denied.addSplit(admitted(a)), pangrova::resource::ObjectReadRejected);
  }
  {
    Source stopped(pool.get(), type, type);
    auto budget = std::make_shared<Budget>(1024 * 1024, tenant);
    stopped.setReadBudget(budget);
    stopped.addSplit(admitted(a));
    budget->requestCancel();
    ContinueFuture future;
    EXPECT_THROW(stopped.next(16, future), pangrova::resource::ObjectReadRejected);
  }
  {
    Source cancelled(pool.get(), type, type);
    cancelled.setReadBudget(std::make_shared<Budget>(1024 * 1024, tenant));
    cancelled.cancel();
    EXPECT_THROW(cancelled.addSplit(admitted(a)), std::runtime_error);
  }

  // Same physical name, original URI, snapshot, authority and byte count. Only the digest changes.
  auto unpinned = a;
  unpinned.expected_file_sha256.clear();
  scan(unpinned, {11, 13, 17}, tenant);
  ASSERT_EQ(a.length, b.length);
  std::filesystem::copy_file(second, first, std::filesystem::copy_options::overwrite_existing);
  {
    Source stale(pool.get(), type, type);
    stale.setReadBudget(std::make_shared<Budget>(1024 * 1024, tenant));
    EXPECT_THROW(stale.addSplit(admitted(a)), pangrova::resource::FileContentError);
  }
  scan(unpinned, {101, 103, 107}, tenant);
  const auto replaced = input(first, a.data_object_id);
  EXPECT_NE(aIds.file, copyFileCacheIds(replaced, tenant)->file);
  scan(replaced, {101, 103, 107}, tenant);
}

TEST_F(RuntimeInitializerTest, ExactParquetRamRangesRequireTheCurrentOriginalVersion) {
  using namespace pangrova::resource;
  using pangrova::resource::test::fixture::qualified;
  NativeRuntimeConfig config;
  enableTestArtifactCache(config);
  config.max_memory_bytes = 1024L * 1024 * 1024;
  initializeVeloxRuntime(config);
  const auto source = pangrova::split::requireExactSourceIdentity(qualified());
  class Original final : public ScopedObjectVersionReader {
   public:
    void readRange(uint64_t offset, uint64_t count, char* destination,
        const ScopedRangeReadContext& context) const override {
      context.beforeCall();
      ++gets;
      if (rejectGet) throw ScopedRangeReadError(RangeStatus::TRANSPORT);
      std::fill_n(destination, count, static_cast<char>('a' + offset % 26));
    }
    ObservedObjectStat statExact(const ScopedRangeReadContext& context) const override {
      context.beforeCall();
      ++heads;
      if (rejectHead) throw ScopedRangeReadError(RangeStatus::AUTHORIZATION);
      if (onHead) onHead();
      return {version, size, std::chrono::sys_seconds{std::chrono::seconds{1}}, std::nullopt};
    }
    mutable int gets = 0;
    mutable int heads = 0;
    std::string version;
    uint64_t size = 0;
    std::function<void()> onHead;
    bool rejectGet = false;
    bool rejectHead = false;
  } reader;
  reader.version = source.provider_version;
  reader.size = source.size;
  auto budget = std::make_shared<TaskObjectReadBudget>(1024 * 1024, "tenant");
  auto cache = ExactParquetRangeCache::forOriginal(source, "tenant", *budget);
  ASSERT_NE(cache, nullptr);
  EXPECT_EQ(ExactParquetRangeCache::forOriginal(source, "other", *budget), nullptr);
  auto otherProvider = pangrova::split::requireExactSourceIdentity(
      pangrova::resource::test::fixture::qualifiedOss());
  EXPECT_EQ(ExactParquetRangeCache::forOriginal(otherProvider, "tenant", *budget), nullptr);

  std::array<char, 8192> out;
  auto read = [&](uint64_t offset, uint64_t length) {
    out.fill('!');
    auto attempt = budget->begin(length);
    ScopedRangeReadContext context;
    context.deadline = ScopedRangeReadContext::Clock::now() + std::chrono::minutes(1);
    context.stopped = [&] { return budget->stopped(); };
    const auto current = [&] {
      if (context.stopped()) throw ScopedRangeReadError(RangeStatus::REVOKED);
      if (ScopedRangeReadContext::Clock::now() >= context.deadline) {
        throw ScopedRangeReadError(RangeStatus::DEADLINE);
      }
    };
    context.beforeCall = [&] {
      current();
      attempt.startCall();
    };
    cache->read(offset, length, out.data(), reader, *budget, attempt, context, current);
  };
  reader.rejectGet = true;
  EXPECT_THROW(read(1, 8192), ScopedRangeReadError);
  reader.rejectGet = false;
  read(1, 8192);
  EXPECT_EQ(reader.gets, 2);
  EXPECT_EQ(reader.heads, 0);
  EXPECT_EQ(budget->snapshot().parquet_range_fill_bytes, 8192);
  EXPECT_EQ(budget->snapshot().parquet_range_hit_bytes, 0);
  EXPECT_EQ(out.back(), 'b');
  // A new task must reserve the entire logical range before consulting a warm entry.
  budget = std::make_shared<TaskObjectReadBudget>(8191, "tenant");
  EXPECT_THROW(read(1, 8192), ObjectReadRejected);
  EXPECT_EQ(reader.heads, 0);
  budget = std::make_shared<TaskObjectReadBudget>(1024 * 1024, "tenant");
  cache = ExactParquetRangeCache::forOriginal(source, "tenant", *budget);
  ASSERT_NE(cache, nullptr);
  read(1, 8192);
  EXPECT_EQ(reader.gets, 2);
  EXPECT_EQ(reader.heads, 1);
  EXPECT_EQ(budget->snapshot().metadata_calls, 1);
  EXPECT_EQ(budget->snapshot().payload_calls, 0);
  EXPECT_EQ(budget->requestedBytes(), 8192);
  EXPECT_EQ(budget->completedReturnedBytes(), 0);
  EXPECT_TRUE(std::all_of(out.begin(), out.end(), [](char value) { return value == 'b'; }));
  read(1, 4096);
  EXPECT_EQ(out[4096], '!');
  read(2, 8192);
  EXPECT_EQ(out.back(), 'c');
  EXPECT_EQ(reader.gets, 4);

  reader.version = "replacement";
  EXPECT_THROW(read(1, 8192), ScopedRangeReadError);
  EXPECT_EQ(out.front(), '!');
  reader.version = source.provider_version;
  --reader.size;
  EXPECT_THROW(read(1, 8192), ScopedRangeReadError);
  EXPECT_EQ(out.front(), '!');
  ++reader.size;
  reader.rejectHead = true;
  EXPECT_THROW(read(1, 8192), ScopedRangeReadError);
  EXPECT_EQ(budget->snapshot().parquet_range_hit_bytes, 8192);
  EXPECT_EQ(budget->snapshot().parquet_range_fill_bytes, 12288);
  EXPECT_EQ(out.front(), '!');
  reader.rejectHead = false;
  reader.onHead = [&] { budget->requestCancel(); };
  EXPECT_THROW(read(1, 8192), ScopedRangeReadError);
  EXPECT_EQ(out.front(), '!');
  EXPECT_EQ(reader.gets, 4);
  EXPECT_EQ(budget->activeReads(), 0);
}

TEST_F(RuntimeInitializerTest, SsdCheckpointExecutorSurvivesStartupRollbackAndReinitialization) {
  NativeRuntimeConfig config;
  enableTestArtifactCache(config);
  const auto root = std::filesystem::path(config.artifact_cache_path);
  config.ssd_cache_path = (root / "pages").string();
  config.ssd_cache_bytes = 64L * 1024 * 1024;
  config.ssd_shards = 1;
  config.checkpoint_interval_bytes = 4L * 1024 * 1024;
  config.artifact_cache_path = (root / "artifacts").string();
  auto broken = config;
  broken.artifact_cache_bytes = 0;  // Artifact configuration follows SSD installation.
  EXPECT_THROW(initializeVeloxRuntime(broken), std::invalid_argument);
  EXPECT_EQ(globalAsyncDataCache(), nullptr);
  const auto checkpoint = std::filesystem::path(config.ssd_cache_path) / "pages-0.cpt";
  ASSERT_TRUE(std::filesystem::is_regular_file(checkpoint));
  EXPECT_GT(std::filesystem::file_size(checkpoint), 0);
  initializeVeloxRuntime(config);
  initializeVeloxRuntime(config);
  ASSERT_NE(globalAsyncDataCache(), nullptr);
  ASSERT_NE(globalAsyncDataCache()->ssdCache(), nullptr);
  shutdownVeloxRuntime();
  shutdownVeloxRuntime();
  EXPECT_EQ(globalAsyncDataCache(), nullptr);
  EXPECT_NO_THROW((void)pangrova::resource::WorkerCacheDirectory(config.ssd_cache_path));
}

TEST_F(RuntimeInitializerTest, ExactParquetSsdRejectsMisboundIntactCheckpointAndSharedDirectory) {
  using namespace pangrova::resource;
  NativeRuntimeConfig config;
  enableTestArtifactCache(config);
  const auto root = std::filesystem::path(config.artifact_cache_path);
  const auto pages = root / "pages";
  config.artifact_cache_path = (root / "artifacts").string();
  std::filesystem::create_directory(config.artifact_cache_path);
  config.max_memory_bytes = 1024L * 1024 * 1024;
  config.ssd_cache_path = pages.string();
  config.ssd_cache_bytes = 64L * 1024 * 1024;
  config.ssd_shards = 1;
  config.checkpoint_interval_bytes = 4L * 1024 * 1024;
  std::filesystem::create_directory(pages);
  std::filesystem::permissions(pages, std::filesystem::perms::group_read, std::filesystem::perm_options::add);
  EXPECT_THROW(initializeVeloxRuntime(config), std::invalid_argument);
  EXPECT_TRUE(std::filesystem::is_empty(pages));
  std::filesystem::permissions(pages, std::filesystem::perms::owner_all);
  initializeVeloxRuntime(config);

  const auto source = pangrova::split::requireExactSourceIdentity(pangrova::resource::test::fixture::qualified());
  class Reader final : public ScopedObjectVersionReader {
   public:
    explicit Reader(const split::ExactSourceIdentity& source) : source_(source) {}
    void readRange(uint64_t, uint64_t count, char* destination, const ScopedRangeReadContext& context) const override {
      context.beforeCall();
      ++gets;
      std::fill_n(destination, count, 'x');
    }
    ObservedObjectStat statExact(const ScopedRangeReadContext& context) const override {
      context.beforeCall();
      ++heads;
      return {source_.provider_version, source_.size, std::chrono::sys_seconds{}, std::nullopt};
    }
    const split::ExactSourceIdentity& source_;
    mutable int gets = 0;
    mutable int heads = 0;
  } reader(source);
  std::array<char, 4097> out;
  auto budget = std::make_shared<TaskObjectReadBudget>(4096, "tenant");
  const auto read = [&](uint64_t length) {
    out.fill('!');
    auto cache = ExactParquetRangeCache::forOriginal(source, "tenant", *budget);
    ASSERT_NE(cache, nullptr);
    auto attempt = budget->begin(length);
    ScopedRangeReadContext context;
    context.deadline = ScopedRangeReadContext::Clock::now() + std::chrono::minutes(1);
    context.stopped = [&] { return budget->stopped(); };
    context.beforeCall = [&] { attempt.startCall(); };
    cache->read(7, length, out.data(), reader, *budget, attempt, context, [&] {
      if (context.stopped()) throw ScopedRangeReadError(RangeStatus::REVOKED);
    });
  };
  read(4096);
  EXPECT_EQ(out[4095], 'x');
  EXPECT_EQ(out.back(), '!');
  shutdownVeloxRuntime();

  // Change only the logical range length in the isolated checkpoint. 4096 and
  // 4097 have identical padded record sizes. The run's CRC remains valid.
  const auto checkpoint = pages / "pages-0.cpt";
  {
    std::ifstream input(checkpoint, std::ios::binary);
    std::string index((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
    const std::string marker = ":ssd-v1:4096";
    const auto position = index.find(marker);
    ASSERT_NE(position, std::string::npos);
    index[position + marker.size() - 1] = '7';
    std::ofstream output(checkpoint, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(output.write(index.data(), index.size()));
  }
  initializeVeloxRuntime(config);
  EXPECT_THROW(read(4097), ObjectReadRejected);
  EXPECT_EQ(reader.heads, 0);
  budget = std::make_shared<TaskObjectReadBudget>(4097, "tenant");
  EXPECT_THROW(read(4097), ScopedRangeReadError);
  EXPECT_EQ(reader.heads, 1);
  EXPECT_EQ(reader.gets, 1);
  EXPECT_EQ(out.front(), '!');
  EXPECT_EQ(budget->activeReads(), 0);
  EXPECT_EQ(budget->snapshot().parquet_range_hit_bytes, 0);
  EXPECT_EQ(budget->snapshot().parquet_range_fill_bytes, 0);
  // A new admitted read may repopulate the quarantined key from its original.
  budget = std::make_shared<TaskObjectReadBudget>(4097, "tenant");
  read(4097);
  EXPECT_EQ(reader.gets, 2);
  EXPECT_EQ(out.back(), 'x');
  EXPECT_EQ(budget->snapshot().parquet_range_fill_bytes, 4097);
}

// --- Shutdown ---

TEST_F(RuntimeInitializerTest, ShutdownCleansAllState) {
  NativeRuntimeConfig config;
  enableTestArtifactCache(config);
  initializeVeloxRuntime(config);

  EXPECT_NE(globalVeloxMemoryGovernor(), nullptr);
  EXPECT_NE(globalAsyncDataCache(), nullptr);

  shutdownVeloxRuntime();

  EXPECT_EQ(globalVeloxMemoryGovernor(), nullptr);
  EXPECT_EQ(globalAsyncDataCache(), nullptr);
}

TEST_F(RuntimeInitializerTest, ReinitAfterShutdownWorks) {
  NativeRuntimeConfig config;
  initializeVeloxRuntime(config);
  shutdownVeloxRuntime();

  NativeRuntimeConfig config2;
  config2.max_memory_bytes = 1L * 1024 * 1024 * 1024;
  initializeVeloxRuntime(config2);

  EXPECT_NE(globalVeloxMemoryGovernor(), nullptr);
}

}  // namespace
}  // namespace pangrova::jni::test
