#include <gtest/gtest.h>

#include <openssl/evp.h>

#include <array>
#include <filesystem>
#include <fstream>
#include <string>

#include "TestTempDirectory.h"
#include "engine/resource/artifact/cache/ImmutableArtifactCache.h"
#include "engine/memory/ArrowMemoryResource.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::resource::test {
namespace {

namespace proto = pangrova::protocol::v2;

class CacheTestDirectory final {
 public:
  ~CacheTestDirectory() {
    if (ImmutableArtifactCache::instance().enabled()) {
      ImmutableArtifactCache::instance().shutdown();
    }
  }

  const std::filesystem::path& path() const { return directory_.path(); }

 private:
  pangrova::test::TestTempDirectory directory_;
};

std::string sha256(const std::string& value) {
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int size = 0;
  EXPECT_EQ(EVP_Digest(
      value.data(), value.size(), digest.data(), &size,
      EVP_sha256(), nullptr), 1);
  EXPECT_EQ(size, 32u);
  return {reinterpret_cast<const char*>(digest.data()), size};
}

proto::ArtifactObject createObject(
    const std::filesystem::path& source,
    const std::string& contents) {
  std::ofstream output(source, std::ios::binary | std::ios::trunc);
  output.write(contents.data(), static_cast<std::streamsize>(contents.size()));
  output.close();

  proto::ArtifactObject object;
  object.set_object_id(source.filename().string());
  object.set_opaque_uri(source.string());
  object.set_size_bytes(contents.size());
  object.mutable_checksum()->set_algorithm(
      proto::Checksum::ALGORITHM_SHA256);
  object.mutable_checksum()->set_digest(sha256(contents));
  object.set_object_role("TEST_OBJECT");
  object.set_source_object_id("source-object");
  object.set_row_count(1);
  return object;
}

size_t countCachedObjects(const std::filesystem::path& root) {
  size_t count = 0;
  for (const auto& item : std::filesystem::recursive_directory_iterator(root)) {
    if (item.is_regular_file() && item.path().extension() == ".bin") {
      ++count;
    }
  }
  return count;
}

}  // namespace

TEST(ImmutableArtifactCacheTest, TenantAndPhysicalKeyPartitionColdWarmAndParsedPaths) {
  CacheTestDirectory directory;
  auto& cache = ImmutableArtifactCache::instance();
  const auto root = (directory.path() / "cache").string();
  const std::string data(64, 'x');
  const auto original = createObject(directory.path() / "original", data);
  const auto sibling = createObject(directory.path() / "sibling", data);
  auto left = std::make_shared<resource::TaskObjectReadBudget>(128, "tenant/one");
  auto right = std::make_shared<resource::TaskObjectReadBudget>(64, "tenant/two");
  cache.configure(root, 192);
  const auto path = cache.materialize(original, 64, left).local_path;
  EXPECT_EQ(path.find("tenant/one"), std::string::npos);
  EXPECT_THROW(cache.materialize(original, 0, right), std::runtime_error);
  EXPECT_THROW(cache.materialize(sibling, 0, left), std::runtime_error);
  auto other = cache.materialize(original, 64, right);
  EXPECT_NE(path, other.local_path);
  EXPECT_EQ(other.downloaded_bytes, 64u);
  EXPECT_NE(cache.materialize(sibling, 64, left).local_path, path);
  EXPECT_EQ(cache.usedBytes(), 192u);
  EXPECT_EQ(right->snapshot().cache_hits, 0u);
  proto::ObjectStoreExecutionBinding wrong;
  wrong.set_tenant_id("tenant/two");
  EXPECT_THROW(cache.materialize(original, 0, left, wrong.SerializeAsString()), std::invalid_argument);
  EXPECT_EQ(left->snapshot().cache_hits, 0u);
  other = {};
  cache.shutdown();
  cache.configure(root, 192);
  auto fresh = std::make_shared<resource::TaskObjectReadBudget>(0, "tenant/one");
  EXPECT_EQ(cache.materialize(original, 0, fresh).local_path, path);
  EXPECT_EQ(fresh->snapshot().cache_hits, 1u);
  auto stranger = std::make_shared<resource::TaskObjectReadBudget>(0, "tenant/three");
  EXPECT_THROW(cache.materialize(original, 0, stranger), std::runtime_error);
  EXPECT_THROW(cache.materialize(original, 64, stranger), std::runtime_error);
  EXPECT_EQ(stranger->snapshot().cache_hits, 0u);
  EXPECT_EQ(stranger->snapshot().cache_rejections, 2u);
  EXPECT_EQ(stranger->snapshot().cache_evictions, 0u);
  EXPECT_EQ(cache.usedBytes(), 192u);
  EXPECT_EQ(cache.materialize(original, 0, fresh).local_path, path);
}

TEST(ImmutableArtifactCacheTest, TenantPressureCannotRetireAnotherTenantsObjects) {
  CacheTestDirectory directory;
  auto& cache = ImmutableArtifactCache::instance();
  const auto root = (directory.path() / "cache").string();
  const auto original = createObject(directory.path() / "original", std::string(64, 'a'));
  const auto next = createObject(directory.path() / "next", std::string(64, 'b'));
  const auto oversized = createObject(directory.path() / "oversized", std::string(65, 'c'));
  auto first = std::make_shared<TaskObjectReadBudget>(256, "alice");
  auto other = std::make_shared<TaskObjectReadBudget>(64, "bob");
  EXPECT_THROW(cache.configure(root, 128, 129), std::invalid_argument);
  cache.configure(root, 128, 64);
  EXPECT_THROW(cache.materialize(original, 64), std::invalid_argument);
  const auto oldest = cache.materialize(original, 64, other).local_path;
  auto pinned = cache.materialize(original, 64, first);
  EXPECT_THROW(cache.materialize(next, 64, first), std::runtime_error);
  EXPECT_EQ(first->snapshot().cache_evictions, 0u);
  pinned = {};
  EXPECT_THROW(cache.materialize(oversized, 65, first), std::runtime_error);
  EXPECT_EQ(first->snapshot().cache_evictions, 0u);
  EXPECT_EQ(first->snapshot().cache_rejections, 2u);
  EXPECT_EQ(cache.materialize(next, 64, first).downloaded_bytes, 64u);
  EXPECT_EQ(first->snapshot().cache_evictions, 1u);
  EXPECT_EQ(cache.materialize(original, 0, other).local_path, oldest);
  EXPECT_EQ(cache.usedBytes(), 128u);
  cache.shutdown();
  cache.configure(root, 256, 64);
  EXPECT_EQ(cache.usedBytes(), 128u);
  EXPECT_EQ(cache.materialize(original, 64, first).downloaded_bytes, 64u);
  EXPECT_EQ(first->snapshot().cache_evictions, 2u);
  EXPECT_EQ(cache.materialize(original, 0, other).local_path, oldest);
  EXPECT_EQ(cache.usedBytes(), 128u);
}

TEST(ImmutableArtifactCacheTest, RestartRestoresOnlyEachTenantsOwnBudget) {
  CacheTestDirectory directory;
  auto& cache = ImmutableArtifactCache::instance();
  const auto root = (directory.path() / "cache").string();
  const auto first = createObject(directory.path() / "first", std::string(32, 'a'));
  const auto second = createObject(directory.path() / "second", std::string(32, 'b'));
  const auto alice = std::make_shared<TaskObjectReadBudget>(64, "alice");
  const auto bob = std::make_shared<TaskObjectReadBudget>(32, "bob");
  cache.configure(root, 128);
  const auto retained = cache.materialize(first, 32, bob).local_path;
  cache.materialize(first, 32, alice);
  cache.materialize(second, 32, alice);
  cache.shutdown();
  cache.configure(root, 128, 32);
  EXPECT_EQ(countCachedObjects(root), 2u);
  EXPECT_EQ(cache.usedBytes(), 64u);
  EXPECT_EQ(cache.materialize(first, 0, bob).local_path, retained);
}

TEST(ImmutableArtifactCacheTest, AttributesVerifiedReuseAndAdmissionToTheCallingTaskOnly) {
  CacheTestDirectory directory;
  auto& cache = ImmutableArtifactCache::instance();
  const auto root = (directory.path() / "cache").string();
  const auto left = createObject(directory.path() / "left", std::string(64, 'x'));
  const auto right = createObject(directory.path() / "right", std::string(64, 'y'));
  auto cold = std::make_shared<resource::TaskObjectReadBudget>(64);
  auto reader = std::make_shared<resource::TaskObjectReadBudget>(0);
  auto replacement = std::make_shared<resource::TaskObjectReadBudget>(64);
  cache.configure(root, 64);
  auto pinned = cache.materialize(left, 64, cold);
  EXPECT_EQ(cache.materialize(left, 0, reader).downloaded_bytes, 0u);
  EXPECT_THROW(cache.materialize(right, 64, replacement), std::runtime_error);
  EXPECT_EQ(replacement->snapshot().cache_rejections, 1u);
  EXPECT_EQ(replacement->snapshot().cache_misses, 0u);
  pinned = {};
  cache.shutdown();
  cache.configure(root, 64);
  EXPECT_EQ(cache.materialize(left, 0, reader).downloaded_bytes, 0u);
  EXPECT_EQ(cache.materialize(right, 64, replacement).downloaded_bytes, 64u);
  EXPECT_EQ(cold->snapshot().cache_misses, 1u);
  EXPECT_EQ(cold->snapshot().cache_miss_bytes, 64u);
  EXPECT_EQ(cold->snapshot().cache_hits, 0u);
  EXPECT_EQ(cold->snapshot().cache_evictions, 0u);
  EXPECT_EQ(reader->snapshot().cache_hits, 2u);
  EXPECT_EQ(reader->snapshot().cache_hit_bytes, 128u);
  EXPECT_EQ(reader->snapshot().cache_misses, 0u);
  EXPECT_EQ(reader->requestedBytes(), 0u);
  EXPECT_EQ(replacement->snapshot().cache_evictions, 1u);
  EXPECT_EQ(replacement->snapshot().cache_misses, 1u);
  EXPECT_EQ(replacement->snapshot().cache_rejections, 1u);
}

TEST(ImmutableArtifactCacheTest, RestoresAndVerifiesWarmObjectAfterRestart) {
  CacheTestDirectory directory;
  const std::string contents = "verified immutable artifact";
  auto object = createObject(directory.path() / "remote.bin", contents);
  const auto cache = directory.path() / "cache";

  ImmutableArtifactCache::instance().configure(cache.string(), 1024);
  auto first = ImmutableArtifactCache::instance().materialize(object, 1024);
  EXPECT_EQ(first.downloaded_bytes, contents.size());
  EXPECT_EQ(ImmutableArtifactCache::instance().usedBytes(), contents.size());
  first = {};
  ImmutableArtifactCache::instance().shutdown();

  ImmutableArtifactCache::instance().configure(cache.string(), 1024);
  EXPECT_EQ(ImmutableArtifactCache::instance().usedBytes(), contents.size());
  auto warm = ImmutableArtifactCache::instance().materialize(object, 0);
  EXPECT_EQ(warm.downloaded_bytes, 0u);
  EXPECT_EQ(warm.size_bytes, contents.size());
}

TEST(ImmutableArtifactCacheTest, ColdAndRestartWarmVerificationChargeOnlyOneTaskWindow) {
  CacheTestDirectory directory;
  constexpr int64_t window = 8 * 1024 * 1024;
  const std::string contents(window + 17, 'm');
  auto object = createObject(directory.path() / "remote.bin", contents);
  auto& cache = ImmutableArtifactCache::instance();
  const auto root = (directory.path() / "cache").string();
  arrow::ProxyMemoryPool coldPool(arrow::default_memory_pool());
  memory::ArrowMemoryResource coldOwner(coldPool);
  cache.configure(root, 2 * contents.size());
  auto cold = cache.materialize(object, contents.size(), nullptr, {}, {}, {}, &coldOwner);
  EXPECT_EQ(cold.downloaded_bytes, contents.size());
  EXPECT_EQ(coldPool.max_memory(), window);
  EXPECT_EQ(coldPool.bytes_allocated(), 0);

  arrow::ProxyMemoryPool hitPool(arrow::default_memory_pool());
  memory::ArrowMemoryResource hitOwner(hitPool);
  auto hit = cache.materialize(object, 0, nullptr, {}, {}, {}, &hitOwner);
  EXPECT_EQ(hit.downloaded_bytes, 0);
  EXPECT_EQ(hitPool.max_memory(), 0);
  cold = {};
  hit = {};
  cache.shutdown();

  arrow::ProxyMemoryPool warmPool(arrow::default_memory_pool());
  memory::ArrowMemoryResource warmOwner(warmPool);
  cache.configure(root, 2 * contents.size());
  auto warm = cache.materialize(object, 0, nullptr, {}, {}, {}, &warmOwner);
  EXPECT_EQ(warm.downloaded_bytes, 0);
  EXPECT_EQ(warmPool.max_memory(), window);
  EXPECT_EQ(warmPool.bytes_allocated(), 0);
  std::ifstream input(warm.local_path, std::ios::binary);
  const std::string reopened{std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
  EXPECT_EQ(reopened, contents);
}

TEST(ImmutableArtifactCacheTest, ReplacesCorruptWarmObjectFromCanonicalSource) {
  CacheTestDirectory directory;
  const std::string contents = "canonical bytes for recovery";
  auto object = createObject(directory.path() / "remote.bin", contents);
  const auto cache = directory.path() / "cache";

  ImmutableArtifactCache::instance().configure(cache.string(), 1024);
  auto first = ImmutableArtifactCache::instance().materialize(object, 1024);
  const auto local_path = first.local_path;
  first = {};
  ImmutableArtifactCache::instance().shutdown();
  std::ofstream corrupt(local_path, std::ios::binary | std::ios::trunc);
  corrupt << "corrupt";
  corrupt.close();

  ImmutableArtifactCache::instance().configure(cache.string(), 1024);
  auto recovered = ImmutableArtifactCache::instance().materialize(object, 1024);
  EXPECT_EQ(recovered.downloaded_bytes, contents.size());
  std::ifstream input(recovered.local_path, std::ios::binary);
  EXPECT_EQ(
      std::string(
          std::istreambuf_iterator<char>(input),
          std::istreambuf_iterator<char>()),
      contents);
}

TEST(ImmutableArtifactCacheTest, ReconcilesPersistentFilesToReducedQuota) {
  CacheTestDirectory directory;
  const std::string first_contents(64, 'a');
  const std::string second_contents(64, 'b');
  auto first_object = createObject(
      directory.path() / "remote-first.bin", first_contents);
  auto second_object = createObject(
      directory.path() / "remote-second.bin", second_contents);
  const auto cache = directory.path() / "cache";

  ImmutableArtifactCache::instance().configure(cache.string(), 128);
  auto first = ImmutableArtifactCache::instance().materialize(first_object, 64);
  auto second = ImmutableArtifactCache::instance().materialize(second_object, 64);
  first = {};
  second = {};
  ImmutableArtifactCache::instance().shutdown();

  ImmutableArtifactCache::instance().configure(cache.string(), 64);
  EXPECT_LE(ImmutableArtifactCache::instance().usedBytes(), 64u);
  EXPECT_EQ(countCachedObjects(cache), 1u);
}

TEST(ImmutableArtifactCacheTest, DoesNotEvictTaskPinnedObject) {
  CacheTestDirectory directory;
  const std::string first_contents(64, 'a');
  const std::string second_contents(64, 'b');
  auto first_object = createObject(
      directory.path() / "remote-first.bin", first_contents);
  auto second_object = createObject(
      directory.path() / "remote-second.bin", second_contents);

  ImmutableArtifactCache::instance().configure(
      (directory.path() / "cache").string(), 64);
  auto pinned = ImmutableArtifactCache::instance().materialize(first_object, 64);
  EXPECT_THROW(
      ImmutableArtifactCache::instance().materialize(second_object, 64),
      std::runtime_error);
  EXPECT_TRUE(std::filesystem::exists(pinned.local_path));
  EXPECT_EQ(ImmutableArtifactCache::instance().usedBytes(), 64u);
}

TEST(ImmutableArtifactCacheTest, ConflictingSizeAndShutdownCannotRetirePinnedContent) {
  CacheTestDirectory directory;
  const std::string contents = "original immutable bytes";
  auto object = createObject(directory.path() / "source.bin", contents);
  auto& cache = ImmutableArtifactCache::instance();
  cache.configure((directory.path() / "cache").string(), contents.size());
  auto pinned = cache.materialize(object, contents.size());
  auto conflict = object;
  conflict.set_size_bytes(contents.size() + 1);
  EXPECT_THROW(cache.materialize(conflict, contents.size() + 1), std::invalid_argument);
  EXPECT_EQ(cache.usedBytes(), contents.size());
  EXPECT_TRUE(std::filesystem::exists(pinned.local_path));
  EXPECT_THROW(cache.shutdown(), std::logic_error);
  auto again = cache.materialize(object, 0);
  EXPECT_EQ(again.local_path, pinned.local_path);
  EXPECT_EQ(again.downloaded_bytes, 0u);
  pinned = {};
  again = {};
  EXPECT_NO_THROW(cache.shutdown());
}

TEST(ImmutableArtifactCacheTest, FailedWarmVerificationRetiresOnlyProvenAbsentLocalBytes) {
  CacheTestDirectory directory;
  const std::string contents = "canonical contents";
  auto object = createObject(directory.path() / "source.bin", contents);
  auto& cache = ImmutableArtifactCache::instance();
  const auto cachePath = directory.path() / "cache";
  cache.configure(cachePath.string(), contents.size());
  auto first = cache.materialize(object, contents.size());
  const auto path = first.local_path;
  first = {};
  cache.shutdown();
  {
    std::ofstream corrupt(path, std::ios::binary | std::ios::trunc);
    corrupt << std::string(contents.size(), 'x');
  }
  cache.configure(cachePath.string(), contents.size());
  EXPECT_EQ(cache.usedBytes(), contents.size());
  EXPECT_THROW(cache.materialize(object, 0), std::runtime_error);
  EXPECT_FALSE(std::filesystem::exists(path));
  EXPECT_EQ(cache.usedBytes(), 0u);
  auto retry = cache.materialize(object, contents.size());
  EXPECT_EQ(cache.usedBytes(), contents.size());
  EXPECT_EQ(retry.downloaded_bytes, contents.size());
}

TEST(ImmutableArtifactCacheTest, CancelledTaskDoesNotAcquireAnAlreadyVerifiedCacheEntry) {
  CacheTestDirectory directory;
  const std::string contents = "verified immutable artifact";
  auto object = createObject(directory.path() / "remote.bin", contents);
  ImmutableArtifactCache::instance().configure((directory.path() / "cache").string(), 1024);
  auto leader = ImmutableArtifactCache::instance().materialize(object, 1024);
  auto budget = std::make_shared<resource::TaskObjectReadBudget>(1024);
  budget->requestCancel();
  EXPECT_THROW(ImmutableArtifactCache::instance().materialize(
      object, 0, budget), std::runtime_error);
  EXPECT_THROW(ImmutableArtifactCache::instance().materialize(
      object, 0, nullptr, {}, {}, [] { return true; }), std::runtime_error);
  // The cancelled follower cannot evict or alter the existing leader lease.
  EXPECT_TRUE(std::filesystem::exists(leader.local_path));
  auto another = ImmutableArtifactCache::instance().materialize(object, 0);
  EXPECT_EQ(another.local_path, leader.local_path);
  EXPECT_EQ(another.downloaded_bytes, 0u);
}

TEST(ImmutableArtifactCacheTest, StoppedLeaderDoesNotAdmitAnotherRangeOrPublishItsArtifact) {
  CacheTestDirectory directory;
  constexpr uint64_t window = 8U * 1024U * 1024U;
  const std::string contents(window + 7, 'a');
  auto object = createObject(directory.path() / "remote.bin", contents);
  const auto cache_path = directory.path() / "cache";
  auto& cache = ImmutableArtifactCache::instance();
  cache.configure(cache_path.string(), contents.size());

  auto budget = std::make_shared<resource::TaskObjectReadBudget>(contents.size());
  // The caller's deadline/cancellation predicate becomes true as soon as
  // the first real local-filesystem range has been admitted.
  EXPECT_THROW(cache.materialize(object, contents.size(), budget, {}, {},
      [&] { return budget->requestedBytes() >= window; }), std::runtime_error);
  const auto stopped = budget->snapshot();
  EXPECT_EQ(stopped.cache_misses, 0u);
  EXPECT_EQ(stopped.cache_hits, 0u);
  EXPECT_EQ(stopped.requested_bytes, window);
  EXPECT_EQ(stopped.returned_bytes, window);
  EXPECT_EQ(stopped.payload_calls, 1u);
  EXPECT_EQ(budget->activeReads(), 0u);
  EXPECT_EQ(cache.usedBytes(), 0u);
  EXPECT_EQ(countCachedObjects(cache_path), 0u);

  auto retry = std::make_shared<resource::TaskObjectReadBudget>(contents.size());
  auto materialized = cache.materialize(object, contents.size(), retry);
  EXPECT_EQ(materialized.downloaded_bytes, contents.size());
  EXPECT_EQ(retry->requestedBytes(), contents.size());
  EXPECT_EQ(retry->snapshot().payload_calls, 2u);
  EXPECT_EQ(retry->activeReads(), 0u);
  EXPECT_EQ(cache.usedBytes(), contents.size());
  EXPECT_EQ(countCachedObjects(cache_path), 1u);
}

}  // namespace pangrova::resource::test
