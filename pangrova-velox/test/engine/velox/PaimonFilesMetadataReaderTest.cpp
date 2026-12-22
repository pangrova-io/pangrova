#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <string>
#include <system_error>
#include <unordered_map>
#include <unistd.h>

#include "TestMemoryHelper.h"
#include "folly/json.h"
#include "openssl/evp.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/velox/connector/PaimonFilesMetadataReader.h"
#include "velox/type/Type.h"
#include "velox/vector/FlatVector.h"

namespace pangrova::velox::test {
namespace {
using namespace facebook::velox;

std::string read(const std::filesystem::path& path) {
  std::ifstream stream(path, std::ios::binary);
  if (!stream) throw std::runtime_error("Cannot read Paimon metadata fixture");
  return {std::istreambuf_iterator<char>(stream), std::istreambuf_iterator<char>()};
}
std::string digest(const std::string& bytes) {
  std::string value(32, '\0');
  unsigned int size = 0;
  if (EVP_Digest(bytes.data(), bytes.size(), reinterpret_cast<unsigned char*>(value.data()),
          &size, EVP_sha256(), nullptr) != 1 || size != value.size())
    throw std::runtime_error("Cannot hash Paimon test metadata");
  return value;
}
std::string unhex(const std::string& hex) {
  std::string bytes;
  protocol::v2::PinnedMetadataObject object;
  for (size_t index = 0; index < hex.size(); index += 2)
    bytes += static_cast<char>(std::stoul(hex.substr(index, 2), nullptr, 16));
  return bytes;
}
class Snapshot final {
 public:
  explicit Snapshot(const std::string& contents) {
    char name[] = "/tmp/pangrova-paimon-files-XXXXXX";
    const int descriptor = mkstemp(name);
    if (descriptor < 0) throw std::runtime_error("Cannot create pinned snapshot test file");
    close(descriptor);
    path = name;
    std::ofstream output(path, std::ios::binary);
    output << contents;
  }
  ~Snapshot() { std::filesystem::remove(path); }
  std::string path;
};

RowTypePtr allColumns() {
  return ROW({"partition", "bucket", "file_path", "file_format", "schema_id", "level",
      "record_count", "file_size_in_bytes", "min_key", "max_key", "null_value_counts",
      "min_value_stats", "max_value_stats", "min_sequence_number", "max_sequence_number",
      "creation_time", "deleteRowCount", "file_source", "first_row_id", "write_cols"},
      {VARCHAR(), INTEGER(), VARCHAR(), VARCHAR(), BIGINT(), INTEGER(), BIGINT(), BIGINT(),
       VARCHAR(), VARCHAR(), VARCHAR(), VARCHAR(), VARCHAR(), BIGINT(), BIGINT(), TIMESTAMP(),
       BIGINT(), VARCHAR(), BIGINT(), ARRAY(VARCHAR())});
}

class PaimonFilesMetadataReaderTest : public ::testing::TestWithParam<std::string> {
 protected:
  std::filesystem::path fixtures = std::filesystem::path(__FILE__).parent_path().parent_path().parent_path()
      / "resources" / "paimon";
  std::unique_ptr<Snapshot> snapshot;
  folly::dynamic oracle;
  protocol::v2::PaimonFilesReadContext context;
  std::string manifest;
  std::string bytes;
  protocol::v2::PinnedMetadataObject object;
  std::shared_ptr<facebook::velox::memory::MemoryPool> pool = pangrova::test::testLeafPool("PaimonFiles");

  void SetUp() override {
    oracle = folly::parseJson(read(fixtures / (GetParam() + "-files-oracle.json")));
    snapshot = std::make_unique<Snapshot>(oracle["snapshot"].asString());
    context.mutable_snapshot()->set_uri("file:" + snapshot->path);
    context.mutable_snapshot()->set_length(oracle["snapshot"].asString().size());
    context.mutable_snapshot()->set_sha256(digest(oracle["snapshot"].asString()));
    auto* schema = context.add_schemas();
    schema->set_schema_json(oracle["schema"].asString());
    for (const auto& row : oracle["rows"]) {
      auto* selected = context.add_files();
      selected->set_identifier_sha256(unhex(row["identifier"].asString()));
      selected->set_file_uri(row["file_path"].asString());
    }
    manifest = (fixtures / (GetParam() + "-manifest-entry.avro")).string();
    bytes = read(manifest);
    object.set_uri(manifest);
    object.set_length(bytes.size());
    object.set_sha256(digest(bytes));
  }
  PaimonFilesMetadataReader reader(const RowTypePtr& type,
      const MetadataReadContext& reads = MetadataReadContext::unscoped()) {
    return PaimonFilesMetadataReader(object, 1,
        context.SerializeAsString(), type, pool.get(), reads);
  }
};

// Minimal Avro object container for nullable and malformed range boundaries.
// The SQL suite separately compares unmodified SDK snapshots with PartitionsTable.
std::string deletionRangeContainer() {
  const std::string schema = R"({"type":"record","name":"entry","fields":[
    {"name":"_VERSION","type":"int"},{"name":"_KIND","type":"int"},
    {"name":"_INDEX_TYPE","type":"string"},{"name":"_PARTITION","type":"bytes"},
    {"name":"_FILE_SIZE","type":"long"},
    {"name":"_DELETIONS_VECTORS_RANGES","type":{"type":"array","items":{
      "type":"record","name":"range","fields":[{"name":"f0","type":"string"},
        {"name":"f1","type":"int"},{"name":"f2","type":"int"},
        {"name":"_CARDINALITY","type":["null","long"]}]}}}]})";
  auto encoded = [](uint64_t number) {
    std::string out;
    number <<= 1;
    while (number >= 128) {
      out.push_back(static_cast<char>((number & 127) | 128));
      number >>= 7;
    }
    out.push_back(static_cast<char>(number));
    return out;
  };
  auto string = [&](const std::string& text) { return encoded(text.size()) + text; };
  std::string block;
  for (bool known : {true, false}) {
    block += encoded(1) + encoded(0) + string("DELETION_VECTORS") + string("partition") + encoded(128);
    block += encoded(2) + string("one") + encoded(0) + encoded(16) + encoded(1) + encoded(3);
    block += string("two") + encoded(16) + encoded(16);
    block += known ? encoded(1) + encoded(2) : encoded(0);
    block += encoded(0);
  }
  const std::string sync(16, 's');
  return "Obj\x01" + encoded(1) + string("avro.schema") + string(schema) + encoded(0) + sync +
      encoded(2) + encoded(block.size()) + block + sync;
}

TEST(PaimonPartitionIndexTest, PreservesUnknownCardinalityAndRejectsChangedInventoryOrSnapshot) {
  char name[] = "/tmp/pangrova-paimon-index-XXXXXX";
  ASSERT_NE(mkdtemp(name), nullptr);
  struct Directory {
    std::filesystem::path root;
    ~Directory() {
      std::error_code ignored;
      std::filesystem::remove_all(root, ignored);
    }
  } dir{name};
  std::filesystem::create_directory(dir.root / "snapshot");
  std::filesystem::create_directory(dir.root / "manifest");
  auto pin = [&](const std::string& path, const std::string& bytes) {
    std::ofstream file(dir.root / path, std::ios::binary);
    file << bytes;
    protocol::v2::PinnedMetadataObject result;
    result.set_uri("file:" + (dir.root / path).string());
    result.set_length(bytes.size());
    result.set_sha256(digest(bytes));
    return result;
  };
  auto pool = pangrova::test::testLeafPool("PaimonPartitionIndex");
  protocol::v2::PaimonFilesReadContext ctx;
  *ctx.mutable_snapshot() = pin("snapshot/snapshot-1",
      R"({"id":1,"schemaId":0,"indexManifest":"index-manifest-a"})");
  ctx.add_schemas()->set_schema_json(R"({"id":0,"fields":[],"partitionDefaultName":"missing"})");
  auto* index = ctx.mutable_partition_index();
  const auto object = pin("manifest/index-manifest-a", deletionRangeContainer());
  *index->mutable_manifest() = object;
  index->set_entry_count(2);
  index->set_range_count(4);
  auto reader = [&]() {
    return PaimonFilesMetadataReader(object, 1, ctx.SerializeAsString(),
        ROW({"data_file_count", "dv_cardinality", "record_count"}, {BIGINT(), BIGINT(), BIGINT()}), pool.get());
  };
  auto input = reader();
  auto known = input.next(1);
  ASSERT_NE(known, nullptr);
  EXPECT_EQ(known->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 0);
  EXPECT_EQ(known->childAt(1)->asFlatVector<int64_t>()->valueAt(0), 5);
  EXPECT_TRUE(known->childAt(2)->isNullAt(0));
  auto unknown = input.next(1);
  ASSERT_NE(unknown, nullptr);
  EXPECT_TRUE(unknown->childAt(1)->isNullAt(0));
  EXPECT_EQ(input.next(1), nullptr);
  index->set_range_count(3);
  EXPECT_THROW(reader().next(10), std::runtime_error);
  index->set_range_count(5);
  EXPECT_THROW(reader().next(10), std::runtime_error);
  index->set_range_count(4);
  index->set_snapshot_schema_id(1);
  EXPECT_THROW(reader(), std::runtime_error);
  index->set_snapshot_schema_id(0);
  *ctx.mutable_snapshot() = pin("snapshot/snapshot-1",
      R"({"id":1,"schemaId":0,"indexManifest":"index-manifest-b"})");
  EXPECT_THROW(reader(), std::runtime_error);
}

TEST_P(PaimonFilesMetadataReaderTest, AllTwentyColumnsMatchTheActualSdkIncludingNulls) {
  auto type = allColumns();
  auto input = reader(type);
  size_t count = 0;
  while (auto batch = input.next(1)) {
    ASSERT_EQ(batch->size(), 1);
    auto uri = batch->childAt(2)->asFlatVector<StringView>()->valueAt(0).str();
    const folly::dynamic* expected = nullptr;
    for (const auto& row : oracle["rows"]) if (row["file_path"] == uri) expected = &row;
    ASSERT_NE(expected, nullptr);
    for (uint32_t column = 0; column < type->size(); ++column) {
      SCOPED_TRACE(type->nameOf(column));
      const auto& value = (*expected)[type->nameOf(column)];
      const auto vector = batch->childAt(column);
      ASSERT_EQ(vector->isNullAt(0), value.isNull());
      if (value.isNull()) continue;
      switch (vector->typeKind()) {
        case TypeKind::VARCHAR: EXPECT_EQ(vector->asFlatVector<StringView>()->valueAt(0).str(), value.asString()); break;
        case TypeKind::INTEGER: EXPECT_EQ(vector->asFlatVector<int32_t>()->valueAt(0), value.asInt()); break;
        case TypeKind::BIGINT: EXPECT_EQ(vector->asFlatVector<int64_t>()->valueAt(0), value.asInt()); break;
        case TypeKind::TIMESTAMP: EXPECT_EQ(vector->asFlatVector<Timestamp>()->valueAt(0).toMillis(), value.asInt()); break;
        case TypeKind::ARRAY: {
          auto* array = vector->as<ArrayVector>();
          ASSERT_EQ(array->sizeAt(0), value.size());
          for (size_t index = 0; index < value.size(); ++index) {
            auto position = array->offsetAt(0) + index;
            ASSERT_EQ(array->elements()->isNullAt(position), value[index].isNull());
            if (!value[index].isNull())
              EXPECT_EQ(array->elements()->asFlatVector<StringView>()->valueAt(position).str(), value[index].asString());
          }
          break;
        }
        default: FAIL() << "Unexpected Paimon metadata type";
      }
    }
    ++count;
  }
  EXPECT_EQ(count, oracle["rows"].size());
}

TEST_P(PaimonFilesMetadataReaderTest, ProjectsSelectedColumnsWithoutChangingActiveFileMembership) {
  auto input = reader(ROW({"partition", "record_count"}, {VARCHAR(), BIGINT()}));
  auto batch = input.next(100);
  ASSERT_NE(batch, nullptr);
  EXPECT_EQ(batch->size(), oracle["rows"].size());
  EXPECT_EQ(input.next(100), nullptr);
}

TEST_P(PaimonFilesMetadataReaderTest, ProjectsPhysicalPartitionGroupingFromTheRetainedManifest) {
  auto schema = folly::parseJson(context.schemas(0).schema_json());
  schema["partitionDefaultName"] = "missing";
  context.mutable_schemas(0)->set_schema_json(folly::toJson(schema));
  auto input = reader(ROW({"partition_identity", "partition_label", "total_buckets", "file_path",
      "data_file_count", "dv_cardinality"},
      {VARBINARY(), VARCHAR(), INTEGER(), VARCHAR(), BIGINT(), BIGINT()}));
  std::unordered_map<std::string, std::string> groups;
  size_t count = 0;
  while (auto batch = input.next(1)) {
    EXPECT_EQ(batch->childAt(4)->asFlatVector<int64_t>()->valueAt(0), 1);
    EXPECT_EQ(batch->childAt(5)->asFlatVector<int64_t>()->valueAt(0), 0);
    const auto raw = batch->childAt(0)->asFlatVector<StringView>()->valueAt(0).str();
    const auto label = batch->childAt(1)->asFlatVector<StringView>()->valueAt(0).str();
    const auto uri = batch->childAt(3)->asFlatVector<StringView>()->valueAt(0).str();
    auto match = std::find_if(oracle["rows"].begin(), oracle["rows"].end(),
        [&](const auto& row) { return row["file_path"].asString() == uri; });
    ASSERT_NE(match, oracle["rows"].end());
    const auto sdk = (*match)["partition"].asString();
    EXPECT_EQ(label, "region=" + sdk.substr(1, sdk.size() - 2));
    EXPECT_EQ(batch->childAt(2)->asFlatVector<int32_t>()->valueAt(0), 1);
    EXPECT_EQ(groups.emplace(raw, label).first->second, label);
    ++count;
  }
  EXPECT_EQ(count, oracle["rows"].size());
}

TEST_P(PaimonFilesMetadataReaderTest, RejectsUnresolvedAndDuplicateSelectedIdentities) {
  context.mutable_files(0)->set_identifier_sha256(std::string(32, 'x'));
  auto input = reader(ROW({"record_count"}, {BIGINT()}));
  EXPECT_THROW(input.next(100), std::runtime_error);
  *context.add_files() = context.files(0);
  EXPECT_THROW(reader(allColumns()), std::runtime_error);
}

TEST_P(PaimonFilesMetadataReaderTest, RejectsSnapshotReplacementAndSchemaDrift) {
  auto changed = oracle["snapshot"].asString();
  changed[0] = '[';
  { std::ofstream output(snapshot->path, std::ios::binary | std::ios::trunc); output << changed; }
  EXPECT_THROW(reader(allColumns()), std::runtime_error);
  { std::ofstream output(snapshot->path, std::ios::binary | std::ios::trunc); output << oracle["snapshot"].asString(); }
  context.mutable_schemas(0)->set_schema_id(1);
  EXPECT_THROW(reader(allColumns()), std::runtime_error);
}

TEST_P(PaimonFilesMetadataReaderTest, RejectsOutputTypeAndManifestHashDrift) {
  EXPECT_THROW(reader(ROW({"bucket"}, {BIGINT()})), std::runtime_error);
  object.set_sha256(std::string(32, 'x'));
  EXPECT_THROW(reader(allColumns()), std::runtime_error);
}

TEST_P(PaimonFilesMetadataReaderTest, NewlyAddedFieldsHaveAllNullStatisticsByFieldIdentity) {
  auto schema = folly::parseJson(oracle["schema"].asString());
  schema["id"] = 1;
  schema["fields"].push_back(folly::dynamic::object("id", 3)("name", "added")("type", "BIGINT"));
  auto* evolved = context.add_schemas();
  evolved->set_schema_id(1);
  evolved->set_schema_json(folly::toJson(schema));
  context.set_read_schema_id(1);
  auto input = reader(ROW({"record_count", "null_value_counts", "min_value_stats"}, {BIGINT(), VARCHAR(), VARCHAR()}));
  auto batch = input.next(100);
  ASSERT_NE(batch, nullptr);
  for (int row = 0; row < batch->size(); ++row) {
    EXPECT_EQ(batch->childAt(1)->asFlatVector<StringView>()->valueAt(row).str().find("{added=1, "), 0);
    EXPECT_EQ(batch->childAt(2)->asFlatVector<StringView>()->valueAt(row).str().find("{added=null, "), 0);
  }
}

TEST_P(PaimonFilesMetadataReaderTest, HistoricalStatsFollowFieldIdentityThroughRenameAndReordering) {
  auto schema = folly::parseJson(oracle["schema"].asString());
  schema["id"] = 1;
  schema["fields"][2]["name"] = "previous_label";
  schema["fields"].push_back(folly::dynamic::object("id", 3)("name", "label")("type", "STRING"));
  schema["highestFieldId"] = 3;
  // Only the read schema moves; the original SDK manifest/file order remains.
  auto reordered = folly::dynamic::array();
  for (size_t index = schema["fields"].size(); index > 0; --index) {
    reordered.push_back(schema["fields"][index - 1]);
  }
  schema["fields"] = std::move(reordered);
  auto* evolved = context.add_schemas();
  evolved->set_schema_id(1);
  evolved->set_schema_json(folly::toJson(schema));
  context.set_read_schema_id(1);
  auto input = reader(ROW({"file_path", "null_value_counts", "min_value_stats", "max_value_stats"},
      {VARCHAR(), VARCHAR(), VARCHAR(), VARCHAR()}));
  size_t count = 0;
  while (auto batch = input.next(1)) {
    ASSERT_EQ(batch->size(), 1);
    const auto uri = batch->childAt(0)->asFlatVector<StringView>()->valueAt(0).str();
    const auto expected = std::find_if(oracle["rows"].begin(), oracle["rows"].end(),
        [&](const auto& row) { return row["file_path"].asString() == uri; });
    ASSERT_NE(expected, oracle["rows"].end());
    const auto replaceLabel = [](std::string value, const std::string& added) {
      const auto position = value.find("label=");
      if (position == std::string::npos) throw std::runtime_error("Original SDK file lacks label statistics");
      value.replace(position, 6, "label=" + added + ", previous_label=");
      return value;
    };
    EXPECT_EQ(batch->childAt(1)->asFlatVector<StringView>()->valueAt(0).str(),
        replaceLabel((*expected)["null_value_counts"].asString(),
            std::to_string((*expected)["record_count"].asInt())));
    EXPECT_EQ(batch->childAt(2)->asFlatVector<StringView>()->valueAt(0).str(),
        replaceLabel((*expected)["min_value_stats"].asString(), "null"));
    EXPECT_EQ(batch->childAt(3)->asFlatVector<StringView>()->valueAt(0).str(),
        replaceLabel((*expected)["max_value_stats"].asString(), "null"));
    ++count;
  }
  EXPECT_EQ(count, oracle["rows"].size());
}

TEST_P(PaimonFilesMetadataReaderTest, SnapshotAndManifestQualificationShareTheTaskGrant) {
  auto grant = context.snapshot().length() + bytes.size();
  auto owner = std::make_shared<pangrova::resource::TaskObjectReadBudget>(grant);
  MetadataReadContext reads(owner, {});
  EXPECT_THROW(reader(allColumns(), reads), std::runtime_error);
  EXPECT_EQ(owner->requestedBytes(), grant);
  EXPECT_EQ(owner->activeReads(), 0);
}

TEST_P(PaimonFilesMetadataReaderTest, CancellationStopsAnAlreadyBufferedAvroBlock) {
  auto owner = std::make_shared<pangrova::resource::TaskObjectReadBudget>(1024 * 1024);
  folly::CancellationSource cancellation;
  MetadataReadContext reads(owner, cancellation.getToken());
  auto input = reader(allColumns(), reads);
  ASSERT_NE(input.next(1), nullptr);
  const auto requested = owner->requestedBytes();
  EXPECT_GT(requested, context.snapshot().length() + bytes.size());
  cancellation.requestCancellation();
  EXPECT_THROW(input.next(1), std::runtime_error);
  EXPECT_EQ(owner->requestedBytes(), requested);
  EXPECT_EQ(owner->activeReads(), 0);
}

INSTANTIATE_TEST_SUITE_P(ActualSdk, PaimonFilesMetadataReaderTest,
    ::testing::Values(std::string("append"), std::string("primary-key"), std::string("projected")),
    [](const ::testing::TestParamInfo<std::string>& info) {
      return info.param == "append" ? "Append" : info.param == "primary-key" ? "PrimaryKey" : "Projected";
    });

}  // namespace
}  // namespace pangrova::velox::test
