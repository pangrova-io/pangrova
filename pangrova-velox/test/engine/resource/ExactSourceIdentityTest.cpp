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

TEST(ExactSourceIdentityTest, JavaSealedExternalMixedReadRetainsItsOriginalIdentity) {
  // Produced by ExactSourceReadContractTest with Java canonical protocol 4.36.2.
  const auto wire = unhex(
      "0a5065786163742d736f757263652d76313a383433333338633731363930356364333162613364646165643463366135"
      "633137383363633238626136646331663635343032386563643764643434353065661207696365626572671a0f6c616b"
      "652e64622e7265636f7264732201312a2273333a2f2f6275636b65742f77617265686f7573652f66696c652e70617271"
      "756574322273333a2f2f6275636b65742f77617265686f7573652f66696c652e7061727175657440c8015a410a046c61"
      "6b651207696365626572671a08696e7374616e636520012a240801122066687aadf862bd776c8fc18b8e9f8e20089714"
      "856ee233b3902a591d0d5f292562fc02080152f702080110011ac2010a2473333a2f2f6275636b65742f77617265686f"
      "7573652f64656c6574652e7061727175657410021a066f6c645f6964280930c8014201074a87010a4b08011220aaaaaa"
      "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa1a1877617265686f7573652f64656c6574652e"
      "70617271756574220864656c6574652d6128c80112200000000000000000000000000000000000000000000000000000"
      "0000000000001a16080712066f6c645f69641a0a63757272656e745f69641aa8010a2673333a2f2f6275636b65742f77"
      "617265686f7573652f706f736974696f6e2e7061727175657410012001280930c80152750a4f08011220aaaaaaaaaaaa"
      "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa1a1a77617265686f7573652f706f736974696f6e2e70"
      "617271756574220a706f736974696f6e2d6128c801122000000000000000000000000000000000000000000000000000"
      "00000000000000180548c8016a4708011220aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
      "aaaa1a1677617265686f7573652f66696c652e706172717565742206646174612d6128c801721573333a2f2f6275636b"
      "65742f77617265686f7573658a014f0a1573333a2f2f6275636b65742f77617265686f7573651214666978747572652d"
      "726567697374726174696f6e1a200000000000000000000000000000000000000000000000000000000000000000");
  DataSplit candidate;
  ASSERT_TRUE(candidate.ParseFromString(wire));
  const auto observed = split::inspectExternalIcebergMixedCandidate(candidate);
  EXPECT_EQ(observed.read_name,
      "exact-source-v1:843338c716905cd31ba3ddaed4c6a5c1783cc28ba6dc1f654028ecd7dd4450ef");
  EXPECT_EQ(observed.provider_version, "data-a");
  EXPECT_EQ(observed.external_root, "s3://bucket/warehouse");
  EXPECT_EQ(observed.external_registration_sha256, std::string(32, '\0'));
  EXPECT_THROW(split::inspectIcebergMixedCandidate(candidate), std::invalid_argument);
  EXPECT_THROW(split::requireExactSourceIdentity(candidate), std::invalid_argument);
  candidate.mutable_external_iceberg_read()->set_external_root("s3://bucket/warehouse/");
  EXPECT_THROW(split::inspectExternalIcebergMixedCandidate(candidate), std::invalid_argument);
}

TEST(ExactSourceIdentityTest, JavaSealedIcebergEqualityCandidateIsNotAnOrdinaryReadGrant) {
  // ExactSourceReadContract.sealIcebergEqualityCandidate, Java canonical protocol 4.36.2.
  const auto wire = unhex(
      "0a5065786163742d736f757263652d76313a333131363363613530353834356234646638646662623231383331623135"
      "656463363965393030666331396538393632336230393763656235306262383632621207696365626572671a0f6c616b"
      "652e64622e7265636f7264732201312a2273333a2f2f6275636b65742f77617265686f7573652f66696c652e70617271"
      "756574322273333a2f2f6275636b65742f77617265686f7573652f66696c652e7061727175657440c8015a410a046c61"
      "6b651207696365626572671a08696e7374616e636520012a240801122066687aadf862bd776c8fc18b8e9f8e20089714"
      "856ee233b3902a591d0d5f292562d101080152cc01080110011ac2010a2473333a2f2f6275636b65742f77617265686f"
      "7573652f64656c6574652e7061727175657410021a066f6c645f6964280930c8014201074a87010a4b08011220aaaaaa"
      "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa1a1877617265686f7573652f64656c6574652e"
      "70617271756574220864656c6574652d6128c80112200000000000000000000000000000000000000000000000000000"
      "0000000000001a16080712066f6c645f69641a0a63757272656e745f696448c8016a4708011220aaaaaaaaaaaaaaaaaa"
      "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa1a1677617265686f7573652f66696c652e7061727175657422"
      "06646174612d6128c801721573333a2f2f6275636b65742f77617265686f757365");
  DataSplit candidate;
  ASSERT_TRUE(candidate.ParseFromString(wire));
  const auto inspected = split::inspectIcebergEqualityCandidate(candidate);
  EXPECT_EQ(inspected.read_name,
      "exact-source-v1:31163ca505845b4df8dfbb21831b15edc69e900fc19e89623b097ceb50bb862b");
  EXPECT_EQ(inspected.provider_version, "data-a");
  EXPECT_THROW(split::requireExactSourceIdentity(candidate), std::invalid_argument);
  auto binding = std::make_shared<ObjectStoreExecutionBinding>();
  *binding->mutable_catalog() = candidate.catalog();
  binding->set_tenant_id("tenant");
  const std::string originalTaskDigest(32, 'x');
  EXPECT_THROW(split::ExactIcebergEqualityReadContext::fromOriginal(
      candidate, binding, "tenant", 1, originalTaskDigest, 1), std::invalid_argument);
  auto* marker = binding->mutable_qualified_iceberg_equality_read();
  marker->set_task_sha256(std::string(32, 'y'));
  marker->set_scope_sha256(candidate.exact_source_revision().scope_sha256());
  marker->set_maximum_decoded_keys(16);
  marker->set_maximum_encoded_key_bytes(1024);
  EXPECT_THROW(split::ExactIcebergEqualityReadContext::fromOriginal(
      candidate, binding, "tenant", 1, originalTaskDigest, 1), std::invalid_argument);
  auto drifted = candidate;
  auto* evidence = drifted.mutable_file_detail()->mutable_iceberg()->mutable_delete_files(0)
      ->mutable_equality_dependency();
  evidence->mutable_original_revision()->set_version_id("delete-b");
  EXPECT_THROW(split::inspectIcebergEqualityCandidate(drifted), std::invalid_argument);
  drifted.mutable_file_detail()->mutable_iceberg()->clear_delete_files();
  EXPECT_THROW(split::requireExactSourceIdentity(drifted), std::invalid_argument);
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

void checkScalarHintOnAcceptedPaimon(const DataSplit& submitted) {
  auto selected = submitted;
  auto* hint = selected.mutable_file_detail()->add_index_eval_hints();
  hint->set_data_file_path(submitted.opaque_location());
  hint->set_index_id("1eb51c6f-76ef-42a6-9288-68c59af0ef6d");
  hint->set_index_type("BTREE");
  hint->set_generation(2);
  hint->set_index_root_uri("s3://session-test/wh/indexes");
  hint->set_index_size_bytes(123);
  hint->set_index_sha256(std::string(32, 'h'));
  hint->mutable_predicate()->set_column("id");
  hint->mutable_predicate()->mutable_equal_to()->mutable_value()->set_int64_value(7);
  auto* receipt = hint->mutable_original_revision();
  receipt->set_provider(ExactObjectRevisionRef::PROVIDER_S3);
  receipt->set_scope_sha256(std::string(32, 'i'));
  receipt->set_size_bytes(123);
  receipt->set_version_id("original-index-version");
  // The file hash is the SHA-256 prefix of the immutable SDK corpus row s3-1-1.pb's data URI.
  const auto prefix = "wh/indexes/v3/lake/db/docs/" + hint->index_id();
  const std::string suffix = "/e6d8e704-c064-42dc-acf8-1bc68ea85211/a294928fc174ff0b3b7cec6263a2037e.idx";
  auto setPath = [&](const std::string& key) {
    receipt->set_object_key(key);
    hint->set_index_file_path("s3://session-test/" + key);
  };
  setPath(prefix + "/g0" + suffix);
  EXPECT_EQ(split::requireExactSourceIdentity(selected).read_name, submitted.split_id());
  EXPECT_EQ(split::inspectPaimonExactSourceIdentity(selected), submitted.split_id());
  for (const auto& component : {"/g3", "/g00", "/g-1", "/../g1"}) {
    setPath(prefix + component + suffix);
    EXPECT_THROW(split::requireExactSourceIdentity(selected), std::invalid_argument);
  }
  setPath(prefix + "/g0" + suffix + ".idx");
  EXPECT_THROW(split::requireExactSourceIdentity(selected), std::invalid_argument);
  setPath(prefix + "/g2" + suffix);
  hint->set_data_file_path(submitted.opaque_location() + ".other");
  EXPECT_THROW(split::requireExactSourceIdentity(selected), std::invalid_argument);
  hint->set_data_file_path(submitted.opaque_location());
  receipt->set_version_id("null");
  EXPECT_THROW(split::requireExactSourceIdentity(selected), std::invalid_argument);
  receipt->set_version_id("original-index-version");
  receipt->set_scope_sha256(submitted.exact_source_revision().scope_sha256());
  EXPECT_THROW(split::requireExactSourceIdentity(selected), std::invalid_argument);
  receipt->set_scope_sha256(std::string(32, 'i'));
  EXPECT_EQ(split::requireExactSourceIdentity(selected).read_name, submitted.split_id());
  selected.mutable_file_detail()->mutable_paimon()->set_needs_merge(true);
  EXPECT_THROW(split::requireExactSourceIdentity(selected), std::invalid_argument);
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
      checkScalarHintOnAcceptedPaimon(submitted);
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
    // Same receipt corpus as PaimonMowExactSourceFileContractTest. The independently
    // sealed LOOKUP declaration selects a merge group instead of a raw visible file.
    if (!oss) {
      auto lookup = source;
      auto* group = lookup.mutable_file_detail()->mutable_paimon();
      group->set_changelog_producer(PAIMON_CHANGELOG_PRODUCER_LOOKUP);
      group->set_needs_merge(true);
      const auto storage = std::make_shared<const ObjectStoreExecutionBinding>(binding);
      const bool indexed = source.file_detail().physical_file_scan().has_deletion_vector();
      lookup.set_split_id(indexed
          ? "exact-source-v1:0c0f5bfafe8e96cea375ec94ceba97eaf05ef2646e6b6e3c74ef85916a0bc2da"
          : "exact-source-v1:e812997bd4492864509adb04481191afaa74dc42acd34fe4e8bdd101ecb886f4");
      const auto original = split::ExactPaimonMorReadContext::fromOriginal(
          lookup, storage, "fixture", 4102444800000ULL);
      EXPECT_EQ(original->size(), 1U);
      if (indexed) {
        auto vector = source.file_detail().physical_file_scan().deletion_vector();
        const auto* dependent = original->vectorFor(0, &vector);
        ASSERT_NE(dependent, nullptr);
        EXPECT_EQ(dependent->provider_version, "vector-v5");
        EXPECT_EQ(dependent->uri, vector.opaque_location());
        EXPECT_THROW(original->vectorFor(0, nullptr), std::invalid_argument);
        vector.set_byte_offset(vector.byte_offset() + 1);
        EXPECT_THROW(original->vectorFor(0, &vector), std::invalid_argument);
        group->mutable_lsm_levels(0)->mutable_files(0)->mutable_scan()->clear_deletion_vector();
        EXPECT_THROW(split::ExactPaimonMorReadContext::fromOriginal(
            lookup, storage, "fixture", 4102444800000ULL), std::invalid_argument);
      } else {
        EXPECT_EQ(original->vectorFor(0, nullptr), nullptr);
      }
    }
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
