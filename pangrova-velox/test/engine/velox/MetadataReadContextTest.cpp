#include <gtest/gtest.h>

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <string>
#include <unistd.h>

#include "TestMemoryHelper.h"
#include "openssl/evp.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/velox/connector/MetadataReadContext.h"
#include "engine/velox/connector/PangrovaVeloxConnector.h"
#include "velox/type/Type.h"
#include "velox/vector/FlatVector.h"

namespace pangrova::velox::test {
namespace {
using namespace facebook::velox;

constexpr auto kSnapshot = R"({"version":3,"id":7,"schemaId":0,"commitUser":"writer",)"
    R"("commitIdentifier":1,"commitKind":"APPEND","timeMillis":1700000000000,)"
    R"("baseManifestList":"base","deltaManifestList":"delta","totalRecordCount":0,"deltaRecordCount":0})";

class MetadataReadContextTest : public ::testing::Test {
 protected:
  std::string path;
  std::string sha;
  std::shared_ptr<facebook::velox::memory::MemoryPool> pool = pangrova::test::testLeafPool("MetadataIoOwner");
  RowTypePtr type = ROW({"snapshot_id"}, {BIGINT()});
  void SetUp() override {
    char name[] = "/tmp/pangrova-metadata-budget-XXXXXX";
    int descriptor = mkstemp(name);
    ASSERT_GE(descriptor, 0);
    close(descriptor);
    path = name;
    { std::ofstream output(path, std::ios::binary); output << kSnapshot; }
    sha.resize(32);
    unsigned int size = 0;
    ASSERT_EQ(EVP_Digest(kSnapshot, std::char_traits<char>::length(kSnapshot),
        reinterpret_cast<unsigned char*>(sha.data()), &size, EVP_sha256(), nullptr), 1);
    ASSERT_EQ(size, 32);
  }
  void TearDown() override { std::filesystem::remove(path); }
  std::shared_ptr<PangrovaConnectorSplit> source() {
    split::SplitConfig config;
    config.file_path = "file:" + path;
    config.file_format = split::FileFormatType::METADATA_JSON;
    config.length = std::char_traits<char>::length(kSnapshot);
    config.system_table = split::SystemTableKind::PAIMON_SNAPSHOTS;
    config.system_table_snapshot_id = 7;
    config.system_table_object_sha256 = sha;
    return std::make_shared<PangrovaConnectorSplit>("paimon", std::move(config));
  }
};

TEST_F(MetadataReadContextTest, TaskMetadataCannotOpenWithoutItsAdmittedOwner) {
  PangrovaVeloxDataSource input(pool.get(), type, type);
  EXPECT_THROW(input.addSplit(source()), std::invalid_argument);
  EXPECT_THROW(MetadataReadContext(nullptr, {}), std::invalid_argument);
}

TEST_F(MetadataReadContextTest, FailedFileOpenCountsAsOneMetadataCallAndReleasesOwner) {
  auto budget = std::make_shared<resource::TaskObjectReadBudget>(0);
  MetadataReadContext reads(budget, {});
  EXPECT_THROW(reads.open("file:" + path + ".missing"), std::exception);
  const auto sample = budget->snapshot();
  EXPECT_EQ(sample.metadata_calls, 1);
  EXPECT_EQ(sample.failed_calls, 1);
  EXPECT_EQ(sample.returned_bytes, 0);
  EXPECT_EQ(budget->activeReads(), 0);
}

TEST_F(MetadataReadContextTest, ActualDataSourceRejectsZeroReadGrantWithoutConsumingBytes) {
  auto budget = std::make_shared<pangrova::resource::TaskObjectReadBudget>(0);
  PangrovaVeloxDataSource input(pool.get(), type, type);
  input.setReadBudget(budget);
  input.addSplit(source());
  ContinueFuture future;
  EXPECT_THROW(input.next(1, future), std::runtime_error);
  EXPECT_EQ(budget->requestedBytes(), 0);
  EXPECT_EQ(budget->activeReads(), 0);
}

TEST_F(MetadataReadContextTest, IcebergJsonIndexingUsesItsActualBackendGrant) {
  const std::string document = R"({"format-version":2,"current-snapshot-id":7,)"
      R"("snapshots":[{"snapshot-id":7,"timestamp-ms":1700000000000,"summary":{"operation":"append"},)"
      R"("manifest-list":"file:/manifest"}],"snapshot-log":[]})";
  { std::ofstream output(path, std::ios::binary | std::ios::trunc); output << document; }
  auto budget = std::make_shared<pangrova::resource::TaskObjectReadBudget>(0);
  PangrovaVeloxDataSource input(pool.get(), type, type);
  input.setReadBudget(budget);
  auto split = source();
  split->splitConfig.system_table = pangrova::split::SystemTableKind::ICEBERG_SNAPSHOTS;
  split->splitConfig.length = document.size();
  try {
    input.addSplit(split);
    FAIL() << "JSON indexing must be charged to the task";
  } catch (const std::runtime_error& failure) {
    EXPECT_NE(std::string(failure.what()).find("requested-read grant exhausted"), std::string::npos);
  }
  EXPECT_EQ(budget->requestedBytes(), 0);
  EXPECT_EQ(budget->activeReads(), 0);
}

TEST_F(MetadataReadContextTest, ConsecutiveMetadataSplitsShareOneTaskGrant) {
  const auto length = std::char_traits<char>::length(kSnapshot);
  auto budget = std::make_shared<pangrova::resource::TaskObjectReadBudget>(length);
  PangrovaVeloxDataSource input(pool.get(), type, type);
  input.setReadBudget(budget);
  ContinueFuture future;
  input.addSplit(source());
  auto first = input.next(1, future);
  ASSERT_TRUE(first.has_value());
  ASSERT_NE(first.value(), nullptr);
  EXPECT_EQ(first.value()->size(), 1);
  EXPECT_EQ(budget->requestedBytes(), length);
  input.addSplit(source());
  EXPECT_THROW(input.next(1, future), std::runtime_error);
  EXPECT_EQ(budget->requestedBytes(), length);
  EXPECT_EQ(budget->activeReads(), 0);
}

TEST_F(MetadataReadContextTest, ReadsConsecutiveAcceptedReceiptsWithoutObjectIo) {
  auto budget = std::make_shared<resource::TaskObjectReadBudget>(0);
  auto columns = ROW({"snapshot_id", "schema_id", "commit_kind", "total_record_count"},
      {BIGINT(), BIGINT(), VARCHAR(), BIGINT()});
  PangrovaVeloxDataSource input(pool.get(), columns, columns);
  input.setReadBudget(budget);
  const auto makeReceipt = [&](int64_t snapshot, int64_t schema, int64_t rows, const std::string& kind) {
    auto receipt = source();
    auto& config = receipt->splitConfig;
    const std::string fingerprint(64, 'a');
    config.system_table = split::SystemTableKind::PAIMON_ACCEPTED_SNAPSHOT;
    config.system_table_snapshot_id = snapshot;
    config.system_table_schema_id = schema;
    config.system_table_paimon_accepted_fingerprint = fingerprint;
    config.system_table_paimon_accepted_json = R"({"id":)" + std::to_string(snapshot) +
        R"(,"schemaId":)" + std::to_string(schema) + R"(,"commitUser":")" + fingerprint +
        R"(","commitKind":")" + kind + R"(","totalRecordCount":)" + std::to_string(rows) + "}";
    const auto& json = config.system_table_paimon_accepted_json;
    config.length = json.size();
    auto& hash = config.system_table_object_sha256;
    unsigned int hashSize = 0;
    if (EVP_Digest(json.data(), json.size(), reinterpret_cast<unsigned char*>(hash.data()),
            &hashSize, EVP_sha256(), nullptr) != 1 || hashSize != 32) {
      throw std::runtime_error("Could not hash the Paimon test receipt");
    }
    config.file_path = "paimon-receipt:";
    constexpr char hex[] = "0123456789abcdef";
    for (unsigned char value : hash) {
      config.file_path.push_back(hex[value >> 4]);
      config.file_path.push_back(hex[value & 0xf]);
    }
    return receipt;
  };

  ContinueFuture future;
  input.addSplit(makeReceipt(7, 2, 9, "APPEND"));
  auto first = input.next(1, future);
  ASSERT_TRUE(first.has_value());
  ASSERT_NE(first.value(), nullptr);
  const auto& firstRow = first.value();
  ASSERT_EQ(firstRow->size(), 1);
  EXPECT_EQ(firstRow->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 7);
  EXPECT_EQ(firstRow->childAt(2)->asFlatVector<StringView>()->valueAt(0).str(), "APPEND");
  auto end = input.next(1, future);
  ASSERT_TRUE(end.has_value());
  EXPECT_EQ(end.value(), nullptr);

  input.addSplit(makeReceipt(8, 2, 9, "COMPACT"));
  auto next = input.next(1, future);
  ASSERT_TRUE(next.has_value());
  ASSERT_NE(next.value(), nullptr);
  const auto& nextRow = next.value();
  ASSERT_EQ(nextRow->size(), 1);
  EXPECT_EQ(nextRow->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 8);
  EXPECT_EQ(nextRow->childAt(1)->asFlatVector<int64_t>()->valueAt(0), 2);
  EXPECT_EQ(nextRow->childAt(2)->asFlatVector<StringView>()->valueAt(0).str(), "COMPACT");
  EXPECT_EQ(nextRow->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 9);
  EXPECT_EQ(budget->requestedBytes(), 0);
  EXPECT_EQ(budget->snapshot().metadata_calls, 0);
  EXPECT_EQ(budget->activeReads(), 0);
}

TEST_F(MetadataReadContextTest, LocalDataSourceCancellationStopsItsMetadataReader) {
  auto budget = std::make_shared<pangrova::resource::TaskObjectReadBudget>(4096);
  PangrovaVeloxDataSource input(pool.get(), type, type);
  input.setReadBudget(budget);
  input.addSplit(source());
  input.cancel();
  ContinueFuture future;
  EXPECT_THROW(input.next(1, future), std::runtime_error);
  EXPECT_EQ(budget->requestedBytes(), 0);
  EXPECT_EQ(budget->activeReads(), 0);
}

TEST_F(MetadataReadContextTest, ReleasedTaskOwnerRejectsOpenBeforeResolvingAnInvalidLocation) {
  auto budget = std::make_shared<pangrova::resource::TaskObjectReadBudget>(4096);
  MetadataReadContext reads(budget, {});
  auto file = reads.open("file:" + path);
  auto size = file->size();
  budget->stopAndDrain();
  EXPECT_EQ(file->size(), size); // An immutable cached size needs no new backend operation.
  try {
    reads.open("unknown-scheme://not-a-real-backend/object");
    FAIL() << "A released owner must not open a backend";
  } catch (const std::runtime_error& failure) {
    EXPECT_NE(std::string(failure.what()).find("cancelled or released"), std::string::npos);
  }
  EXPECT_EQ(budget->activeReads(), 0);
  EXPECT_EQ(budget->snapshot().metadata_calls, 2);
}

}  // namespace
}  // namespace pangrova::velox::test
