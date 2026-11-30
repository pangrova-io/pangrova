#include "ExactSourceIdentityFixture.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/split/ExactSourceIdentity.h"

#include <gtest/gtest.h>
#include <limits>
#include <string>
#include <utility>
#include <vector>

namespace pangrova::resource::test {
namespace {
using namespace fixture;
using namespace protocol::v2;

TEST(ExactSourceIdentityTest, MatchesCanonicalJavaReceiptAndSeparatesPhysicalVersions) {
  auto original = split::requireExactSourceIdentity(qualified());
  auto newer = split::requireExactSourceIdentity(qualified(true));
  EXPECT_EQ(original.uri, newer.uri);
  EXPECT_EQ(original.size, kSize);
  EXPECT_EQ(original.provider_version, "old+version/=");
  EXPECT_EQ(original.read_name, kOriginal);
  EXPECT_EQ(newer.read_name, kNew);
  EXPECT_NE(original.read_name, newer.read_name);
  EXPECT_EQ(original.scope_sha256, newer.scope_sha256);
}

TEST(ExactSourceIdentityTest, OssAndS3ShareIdentityContractButCannotSubstituteProviderOrRoute) {
  const auto original = qualifiedOss();
  auto oss = split::requireExactSourceIdentity(original);
  auto newer = split::requireExactSourceIdentity(qualifiedOss(true));
  EXPECT_EQ(oss.provider, ExactObjectRevisionRef::PROVIDER_OSS);
  EXPECT_EQ(oss.read_name, kOssOriginal);
  EXPECT_EQ(newer.read_name, kOssNew);
  EXPECT_NE(oss.read_name, split::requireExactSourceIdentity(qualified()).read_name);

  ObjectStoreExecutionBinding storage;
  *storage.mutable_catalog() = original.catalog();
  storage.set_tenant_id("tenant");
  storage.set_warehouse_uri("oss://bucket/warehouse");
  auto* settings = storage.mutable_oss();
  settings->set_endpoint("https://127.0.0.1:9000");
  settings->set_region("cn-hangzhou");
  settings->set_path_style_access(true);
  settings->set_tls_enabled(true);
  const auto route = split::requireExactSourceStorageRoute(oss, storage, "tenant");
  EXPECT_EQ(route.bucket, "bucket");
  EXPECT_EQ(route.endpoint, "https://127.0.0.1:9000");
  EXPECT_EQ(route.region, "cn-hangzhou");
  EXPECT_TRUE(route.pathStyle());
  EXPECT_TRUE(route.tls);
  EXPECT_THROW(split::requireExactSourceStorageRoute(oss, storage, "other"), std::invalid_argument);
  auto drift = storage;
  drift.mutable_oss()->set_region("cn-shanghai");
  EXPECT_THROW(split::requireExactSourceStorageRoute(oss, drift, "tenant"), std::invalid_argument);
  drift = storage;
  drift.mutable_oss()->set_endpoint("https://127.0.0.1:9001");
  EXPECT_THROW(split::requireExactSourceStorageRoute(oss, drift, "tenant"), std::invalid_argument);
  drift = storage;
  drift.mutable_oss()->set_path_style_access(false);
  EXPECT_THROW(split::requireExactSourceStorageRoute(oss, drift, "tenant"), std::invalid_argument);
  drift = storage;
  drift.mutable_s3();
  EXPECT_THROW(split::requireExactSourceStorageRoute(oss, drift, "tenant"), std::invalid_argument);
  auto s3 = split::requireExactSourceIdentity(qualified());
  EXPECT_THROW(split::requireExactSourceStorageRoute(s3, storage, "tenant"), std::invalid_argument);
  storage.clear_oss();
  *storage.mutable_catalog() = qualified().catalog();
  storage.set_warehouse_uri("s3://bucket/warehouse");
  auto* s3settings = storage.mutable_s3();
  s3settings->set_endpoint("http://127.0.0.1:9000");
  s3settings->set_region("test-region");
  s3settings->set_path_style_access(true);
  EXPECT_EQ(split::requireExactSourceStorageRoute(s3, storage, "tenant").bucket, "bucket");
  EXPECT_THROW(split::requireExactSourceStorageRoute(oss, storage, "tenant"), std::invalid_argument);
}

TEST(ExactSourceIdentityTest, RejectsStrippedOrChangedReceiptAndUnsupportedReadShape) {
  auto changed = qualified();
  changed.mutable_exact_source_revision()->set_version_id("new");
  EXPECT_THROW(split::requireExactSourceIdentity(changed), std::invalid_argument);
  changed = qualified();
  changed.clear_exact_source_revision();
  EXPECT_THROW(split::requireExactSourceIdentity(changed), std::invalid_argument);
  changed = qualified();
  changed.mutable_exact_source_revision()->set_provider(ExactObjectRevisionRef::PROVIDER_OSS);
  EXPECT_THROW(split::requireExactSourceIdentity(changed), std::invalid_argument);
  changed = qualified();
  changed.mutable_file_detail()->mutable_iceberg()->add_delete_files();
  EXPECT_THROW(split::requireExactSourceIdentity(changed), std::invalid_argument);
  changed = qualified();
  changed.mutable_file_detail()->set_file_format(FILE_FORMAT_ORC);
  EXPECT_THROW(split::requireExactSourceIdentity(changed), std::invalid_argument);
  changed = qualified();
  changed.mutable_file_detail()->mutable_iceberg()->set_snapshot_id(2);
  EXPECT_THROW(split::requireExactSourceIdentity(changed), std::invalid_argument);
  changed = qualified();
  changed.set_start_offset(1);
  EXPECT_THROW(split::requireExactSourceIdentity(changed), std::invalid_argument);
  changed = qualified();
  changed.mutable_exact_source_revision()->set_object_key("warehouse/../other");
  EXPECT_THROW(split::requireExactSourceIdentity(changed), std::invalid_argument);
  changed = qualified();
  changed.GetReflection()->MutableUnknownFields(&changed)->AddVarint(1000, 1);
  EXPECT_THROW(split::requireExactSourceIdentity(changed), std::invalid_argument);
}

TEST(ExactSourceIdentityTest, RangePlanningBoundsEachBackendCallWithoutOverflow) {
  const uint64_t start = 8ULL * 1024 * 1024 * 1024 + 17;
  std::vector<std::pair<uint64_t, uint64_t>> ranges;
  auto capture = [&](uint64_t offset, uint64_t count) { ranges.emplace_back(offset, count); };
  forEachExactReadRange(kSize, start, 2 * kExactReadRangeBytes + 3, capture);
  EXPECT_EQ(ranges, (std::vector<std::pair<uint64_t, uint64_t>>{
      {start, kExactReadRangeBytes}, {start + kExactReadRangeBytes, kExactReadRangeBytes},
      {start + 2 * kExactReadRangeBytes, 3}}));
  ranges.clear();
  forEachExactReadRange(kSize, kSize, 0, capture);
  EXPECT_TRUE(ranges.empty());
  EXPECT_THROW(forEachExactReadRange(kSize, kSize - 1, 2, capture), std::invalid_argument);
  EXPECT_THROW(exactReadAdd(std::numeric_limits<uint64_t>::max(), 1), std::invalid_argument);
  EXPECT_TRUE(ranges.empty());
}

}  // namespace
}  // namespace pangrova::resource::test
