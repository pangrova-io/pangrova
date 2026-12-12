#include "ExactSourceIdentityFixture.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/split/ExactSourceIdentity.h"

#include <gtest/gtest.h>
#include <array>
#include <charconv>
#include <filesystem>
#include <fstream>
#include <sstream>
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

TEST(ExactSourceIdentityTest, InspectsActualPaimonRetainedSdkDescriptorsWithoutAdmittingReaders) {
  const auto path = std::filesystem::path(__FILE__).parent_path().parent_path().parent_path() /
      "resources" / "paimon" / "exact-source-sdk-2.1.1.tsv";
  std::ifstream fixture(path);
  ASSERT_TRUE(fixture.is_open());
  size_t s3 = 0;
  size_t oss = 0;
  for (std::string line; std::getline(fixture, line);) {
    std::array<std::string, 9> fields;
    std::istringstream row(line);
    for (auto& field : fields) ASSERT_TRUE(static_cast<bool>(std::getline(row, field, '\t')));
    SCOPED_TRACE(fields[0]);
    ASSERT_EQ(fields[8].size() % 2, size_t{0});
    std::string bytes;
    bytes.reserve(fields[8].size() / 2);
    for (size_t i = 0; i < fields[8].size(); i += 2) {
      unsigned int value = 0;
      const char* start = fields[8].data() + i;
      const auto parsed = std::from_chars(start, start + 2, value, 16);
      ASSERT_EQ(parsed.ec, std::errc{});
      ASSERT_EQ(parsed.ptr, start + 2);
      bytes.push_back(static_cast<char>(value));
    }
    DataSplit source;
    ASSERT_TRUE(source.ParseFromString(bytes));
    const auto& receipt = source.exact_source_revision();
    if (fields[3] == "S3") {
      EXPECT_EQ(receipt.provider(), ExactObjectRevisionRef::PROVIDER_S3);
      ++s3;
    } else {
      ASSERT_EQ(fields[3], "OSS");
      EXPECT_EQ(receipt.provider(), ExactObjectRevisionRef::PROVIDER_OSS);
      ++oss;
    }
    EXPECT_EQ(source.opaque_location(), fields[4]);
    EXPECT_EQ(receipt.version_id(), fields[5]);
    EXPECT_EQ(receipt.size_bytes(), std::stoull(fields[6]));
    EXPECT_EQ(source.file_detail().physical_file_scan().physical_rows(), std::stoull(fields[7]));
    EXPECT_EQ(split::inspectPaimonExactSourceIdentity(source), fields[2]);
    EXPECT_THROW(split::requireExactSourceIdentity(source), std::invalid_argument);

    if (fields[0] == "s3-1-1.pb") {
      // Calculated by ExactSourceReadContract.attachPaimon over the unchanged SDK-generated file.
      auto submitted = source;
      submitted.set_paimon_exact_table_root("s3://session-test/wh/db/docs");
      submitted.set_split_id("exact-source-v1:47f607ea1019a4efaeacc43d2eac54e6acbc4abe038b895a4e0e942664441ce1");
      const auto admitted = split::requireExactSourceIdentity(submitted);
      EXPECT_EQ(admitted.table_root, submitted.paimon_exact_table_root());
      EXPECT_EQ(admitted.provider_version, receipt.version_id());
      submitted.set_paimon_exact_table_root("s3://session-test/wh/db");
      EXPECT_THROW(split::requireExactSourceIdentity(submitted), std::invalid_argument);
    }

    auto changed = source;
    changed.mutable_file_detail()->mutable_paimon()->set_needs_merge(true);
    EXPECT_THROW(split::inspectPaimonExactSourceIdentity(changed), std::invalid_argument);
    changed = source;
    changed.mutable_file_detail()->mutable_physical_file_scan()->mutable_deletion_vector();
    EXPECT_THROW(split::inspectPaimonExactSourceIdentity(changed), std::invalid_argument);
    changed = source;
    changed.mutable_file_detail()->mutable_paimon()->mutable_lsm_levels(0)->add_files();
    EXPECT_THROW(split::inspectPaimonExactSourceIdentity(changed), std::invalid_argument);
    changed = source;
    changed.mutable_exact_source_revision()->set_version_id("different-retained-version");
    EXPECT_THROW(split::inspectPaimonExactSourceIdentity(changed), std::invalid_argument);
    ASSERT_GT(source.partition_values_size(), 0);
    changed = source;
    changed.mutable_partition_values(0)->mutable_value()->set_int64_value(1);
    EXPECT_THROW(split::inspectPaimonExactSourceIdentity(changed), std::invalid_argument);
  }
  EXPECT_EQ(s3, size_t{6});
  EXPECT_EQ(oss, size_t{6});
}

TEST(ExactSourceIdentityTest, PreservesOfficialPaimonPrimaryKeyGroupsAndEveryOriginalVersion) {
  const auto groups = actualPaimonMorGroups();
  ASSERT_FALSE(groups.empty());
  size_t s3Groups = 0;
  size_t ossGroups = 0;
  size_t multipleMemberGroups = 0;
  constexpr uint64_t deadline = 4102444800000ULL;
  for (const auto& original : groups) {
    SCOPED_TRACE(original.capture);
    const auto& source = original.source;
    EXPECT_EQ(source.split_id(), original.expected_id);
    EXPECT_EQ(source.source_snapshot(), original.expected_snapshot);
    const auto provider = source.exact_source_revision().provider();
    if (original.expected_provider == "s3") {
      EXPECT_EQ(provider, ExactObjectRevisionRef::PROVIDER_S3);
      ++s3Groups;
    } else {
      ASSERT_EQ(original.expected_provider, "oss");
      EXPECT_EQ(provider, ExactObjectRevisionRef::PROVIDER_OSS);
      ++ossGroups;
    }
    const auto binding = std::make_shared<const ObjectStoreExecutionBinding>(original.binding);
    const auto group = split::ExactPaimonMorReadContext::fromOriginal(
        source, binding, binding->tenant_id(), deadline);
    ASSERT_EQ(group->size(), original.expected_members);
    EXPECT_EQ(group->deadlineEpochMs(), deadline);
    EXPECT_EQ(group->storage().SerializeAsString(), binding->SerializeAsString());
    if (group->size() > 1) ++multipleMemberGroups;
    size_t ordinal = 0;
    for (const auto& level : source.file_detail().paimon().lsm_levels()) {
      for (const auto& file : level.files()) {
        ASSERT_LT(ordinal, group->size());
        const auto& identity = group->member(ordinal);
        const auto& exact = file.exact_revision();
        EXPECT_EQ(identity.provider, provider);
        EXPECT_EQ(identity.uri, file.opaque_location());
        EXPECT_EQ(identity.object_key, exact.object_key());
        EXPECT_EQ(identity.provider_version, exact.version_id());
        EXPECT_EQ(identity.size, file.file_size());
        EXPECT_EQ(identity.scope_sha256, exact.scope_sha256());
        EXPECT_EQ(identity.read_name, original.expected_id + ":member:" + std::to_string(ordinal));
        ++ordinal;
      }
    }
    EXPECT_EQ(ordinal, group->size());
  }
  EXPECT_EQ(s3Groups, 6U);
  EXPECT_EQ(ossGroups, 6U);
  EXPECT_GT(multipleMemberGroups, 0U);
}

// Canonical positive shape emitted by the actual Java retained MOW contract.
// This neutral contract fixture is not an official SDK data-format qualification.
TEST(ExactSourceIdentityTest, RetainedPaimonMowBindsBothOriginalExactFileVersions) {
  const auto path = std::filesystem::path(__FILE__).parent_path().parent_path().parent_path() /
      "resources" / "paimon" / "exact-mow-contract.tsv";
  std::ifstream fixture(path);
  ASSERT_TRUE(fixture.good());
  size_t s3Count = 0;
  size_t ossCount = 0;
  for (std::string line; std::getline(fixture, line);) {
    std::array<std::string, 7> fields;
    std::istringstream row(line);
    for (auto& field : fields) {
      ASSERT_TRUE(static_cast<bool>(std::getline(row, field, '\t')));
    }
    if (fields[0] == "capture") continue;
    SCOPED_TRACE(fields[0]);
    DataSplit source;
    ObjectStoreExecutionBinding binding;
    ASSERT_TRUE(source.ParseFromString(unhex(fields[5])));
    ASSERT_TRUE(binding.ParseFromString(unhex(fields[6])));
    ASSERT_TRUE(fields[1] == "S3" || fields[1] == "OSS");
    ASSERT_EQ(source.source_snapshot(), fields[2]);
    auto data = split::requireExactSourceIdentity(source);
    const bool oss = fields[1] == "OSS";
    EXPECT_EQ(data.provider, oss ? ExactObjectRevisionRef::PROVIDER_OSS : ExactObjectRevisionRef::PROVIDER_S3);
    EXPECT_EQ(data.read_name, fields[3]);
    EXPECT_EQ(data.provider_version, "data-v5");
    EXPECT_EQ(data.size, 200);
    EXPECT_EQ(split::requireExactSourceStorageRoute(data, binding, "fixture").bucket, "bucket");
    const auto& scan = source.file_detail().physical_file_scan();
    if (fields[0] == "MOW_WITH_DV" || fields[0] == "OSS_MOW_WITH_DV") {
      ASSERT_EQ(fields[4], "2");
      ASSERT_TRUE(scan.has_deletion_vector());
      auto vector = split::requirePaimonExactDeletionVectorIdentity(source);
      EXPECT_EQ(vector.provider, data.provider);
      EXPECT_EQ(vector.uri, scan.deletion_vector().opaque_location());
      EXPECT_EQ(vector.provider_version, "vector-v5");
      EXPECT_EQ(vector.size, 64);
      EXPECT_EQ(vector.read_name, data.read_name + ":deletion-vector");
      EXPECT_EQ(vector.scope_sha256, data.scope_sha256);
      EXPECT_EQ(vector.table_root, data.table_root);
      EXPECT_EQ(split::requireExactSourceStorageRoute(vector, binding, "fixture").bucket, "bucket");
    } else {
      ASSERT_TRUE(fields[0] == "MOW_WITHOUT_DV" || fields[0] == "OSS_MOW_WITHOUT_DV");
      EXPECT_EQ(fields[4], "1");
      EXPECT_FALSE(scan.has_deletion_vector());
    }
    if (oss) ++ossCount;
    else ++s3Count;
  }
  EXPECT_EQ(s3Count, 2);
  EXPECT_EQ(ossCount, 2);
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
