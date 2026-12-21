#include "engine/velox/connector/PangrovaVeloxConnector.h"
#include "engine/velox/connector/ColumnAssignmentDataSource.h"
#include "engine/velox/connector/PangrovaTableHandle.h"

#include "TestMemoryHelper.h"
#include "OrdinaryOssReadFixture.h"
#include "engine/split/ExactSourceIdentity.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/velox/filter/PendingFilterRegistry.h"
#include "engine/velox/filter/DynamicFilterConverter.h"
#include "velox/common/file/File.h"
#include "velox/dwio/common/BufferedInput.h"
#include "velox/dwio/common/FileSink.h"
#include "velox/dwio/parquet/reader/ParquetReader.h"
#include "velox/dwio/parquet/writer/Writer.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/tests/utils/VectorMaker.h"

#include <folly/ScopeGuard.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace pangrova::velox::test {
namespace {
namespace sdk = facebook::velox;

void writeParquet(const std::string& path, const sdk::RowVectorPtr& rows,
                  sdk::memory::MemoryPool& root, sdk::memory::MemoryPool& pool) {
  auto config = std::make_shared<const sdk::config::ConfigBase>(
      std::unordered_map<std::string, std::string>{});
  sdk::parquet::WriterOptions options;
  options.memoryPool = &root;
  options.compressionKind = sdk::common::CompressionKind_NONE;
  options.enableDictionary = false;
  options.flushPolicyFactory = [] {
    return std::make_unique<sdk::parquet::DefaultFlushPolicy>(3, std::numeric_limits<int64_t>::max());
  };
  sdk::dwio::common::FileSink::Options sinkOptions{
      .connectorProperties = config, .pool = &pool};
  sdk::parquet::Writer writer(
      std::make_unique<sdk::dwio::common::LocalFileSink>(path, sinkOptions), options, rows->rowType());
  writer.write(rows);
  writer.close();
}

int64_t metric(
    const std::unordered_map<std::string, sdk::RuntimeMetric>& stats,
    const std::string& name) {
  const auto it = stats.find(name);
  return it == stats.end() ? 0 : it->second.sum;
}

// Actual DWIO Parquet bytes and rows, carried through the retained-source
// provider SPI using a deterministic in-process source. Transport and linked
// SDK behavior are qualified separately by pangrova_oss_range_qualification.
struct LocalExactReadProbe {
  uint64_t calls = 0;
  uint64_t bytes = 0;
};

class LocalExactParquetReader final : public resource::ScopedObjectVersionReader {
 public:
  LocalExactParquetReader(std::shared_ptr<const std::string> file,
      std::shared_ptr<LocalExactReadProbe> probe) : file_(std::move(file)), probe_(std::move(probe)) {}

  void readRange(uint64_t offset, uint64_t count, char* destination,
      const resource::ScopedRangeReadContext& context) const override {
    if (!context.beforeCall || !context.stopped || context.stopped() || !destination
        || offset > file_->size() || count > file_->size() - offset) {
      throw std::logic_error("Private exact scan fixture requires a bounded joined read");
    }
    context.beforeCall();
    ++probe_->calls;
    probe_->bytes += count;
    std::copy_n(file_->data() + offset, count, destination);
  }

 private:
  const std::shared_ptr<const std::string> file_;
  const std::shared_ptr<LocalExactReadProbe> probe_;
};

TEST(ParquetRangeScanTest, RetainedIcebergAndPaimonUseTheSameExactProviderBoundary) {
  char temp[] = "/tmp/pangrova-retained-exact-scan-XXXXXX";
  ASSERT_NE(mkdtemp(temp), nullptr);
  const std::filesystem::path directory(temp);
  auto cleanup = folly::makeGuard([&] { std::filesystem::remove_all(directory); });
  auto root = pangrova::test::testRootPool("RetainedExactFormatScan");
  auto pool = root->addLeafChild("scan");
  sdk::test::VectorMaker maker(pool.get());
  const std::vector<int64_t> expected{10, 11, 12, 20, 21, 22};
  auto rows = maker.rowVector({"id"}, {maker.flatVector<int64_t>(expected)});
  const auto path = (directory / "original.parquet").string();
  writeParquet(path, rows, *root, *pool);
  std::ifstream input(path, std::ios::binary);
  ASSERT_TRUE(input.good());
  auto bytes = std::make_shared<const std::string>(
      std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
  ASSERT_GT(bytes->size(), 0);

  for (const bool paimon : {false, true}) {
    SCOPED_TRACE(paimon ? "Paimon exact whole append" : "Iceberg retained whole file");
    const auto task = resource::test::oss::retainedFormatInput(
        "https://127.0.0.1:443", paimon, bytes->size(), expected.size());
    const auto& original = task.splits(0);
    const auto& storage = task.worker_local_storage_bindings(0);
    auto budget = std::make_shared<resource::TaskObjectReadBudget>(bytes->size() * 64);
    auto probe = std::make_shared<LocalExactReadProbe>();
    unsigned opens = 0;
    resource::ScopedSourceReaderFactory provider =
        [&](const protocol::v2::DataSplit& selected,
            const protocol::v2::ObjectStoreExecutionBinding& admitted, const std::string& tenant) {
          ++opens;
          EXPECT_EQ(tenant, task.security().tenant_id());
          EXPECT_EQ(selected.SerializeAsString(), original.SerializeAsString());
          EXPECT_EQ(admitted.SerializeAsString(), storage.SerializeAsString());
          EXPECT_EQ(budget->activeReads(), 1);
          return std::make_unique<LocalExactParquetReader>(bytes, probe);
        };

    std::vector<int64_t> actual;
    std::vector<int64_t> positions;
    const auto projection = sdk::ROW(
        {std::string(kPhysicalRowPositionColumnName), "id"}, {sdk::BIGINT(), sdk::BIGINT()});
    {
      PangrovaVeloxDataSource source(pool.get(), projection, rows->rowType(),
          "", "", nullptr, kDefaultBatchTargetBytes, 1L * 1024 * 1024, nullptr, nullptr, provider);
      source.setReadBudget(budget);
      split::SplitConfig selected;
      selected.connector_id = original.connector_id();
      selected.split_id = original.split_id();
      selected.table_name = original.source_id();
      selected.source_snapshot = original.source_snapshot();
      selected.data_object_id = original.data_object_id();
      selected.file_path = original.opaque_location();
      selected.file_format = split::FileFormatType::PARQUET;
      selected.length = static_cast<int64_t>(original.length());
      selected.exact_source = std::make_shared<const split::ExactSourceReadContext>(
          original, std::make_shared<const protocol::v2::ObjectStoreExecutionBinding>(storage),
          task.deadline_epoch_ms());
      if (paimon) {
        selected.paimon.emplace().snapshot_id = 1;
      } else {
        selected.iceberg.emplace().snapshot_id = 1;
        selected.iceberg->data_file_size_bytes = selected.length;
      }
      source.addSplit(std::make_shared<PangrovaConnectorSplit>(
          PangrovaVeloxConnector::kConnectorId, selected));
      sdk::ContinueFuture future = folly::makeSemiFuture();
      for (auto batch = source.next(2, future); batch && *batch; batch = source.next(2, future)) {
        ASSERT_EQ((*batch)->type()->toString(), projection->toString());
        sdk::DecodedVector locators(*(*batch)->childAt(0));
        sdk::DecodedVector decoded(*(*batch)->childAt(1));
        for (sdk::vector_size_t row = 0; row < (*batch)->size(); ++row) {
          ASSERT_FALSE(locators.isNullAt(row));
          positions.push_back(locators.valueAt<int64_t>(row));
          actual.push_back(decoded.valueAt<int64_t>(row));
        }
      }
    }
    EXPECT_EQ(actual, expected);
    EXPECT_EQ(positions, (std::vector<int64_t>{0, 1, 2, 3, 4, 5}));
    EXPECT_EQ(opens, 1);
    EXPECT_GT(probe->calls, 0);
    const auto reads = budget->snapshot();
    EXPECT_EQ(reads.payload_calls, probe->calls);
    EXPECT_EQ(reads.requested_bytes, probe->bytes);
    EXPECT_EQ(reads.returned_bytes, probe->bytes);
    EXPECT_EQ(reads.failed_calls, 0);
    EXPECT_EQ(budget->activeReads(), 0);
    budget->stopAndDrain();
  }
}

TEST(ParquetRangeScanTest, PartitionedRenamedHistoricalFilesKeepValuesAndPromotion) {
  char temp[] = "/tmp/pangrova-partition-evolution-XXXXXX";
  ASSERT_NE(mkdtemp(temp), nullptr);
  const std::filesystem::path directory(temp);
  auto cleanup = folly::makeGuard([&] { std::filesystem::remove_all(directory); });
  auto root = pangrova::test::testRootPool("PartitionedSchemaEvolution");
  auto pool = root->addLeafChild("scan");
  sdk::test::VectorMaker maker(pool.get());
  const auto logical = sdk::ROW({"region", "content", "quantity", "id"},
      {sdk::VARCHAR(), sdk::VARCHAR(), sdk::BIGINT(), sdk::BIGINT()});
  // The same selected partition can originate in ordinary Paimon data (its
  // partition column is physically present) or an Iceberg partition value
  // supplied by file metadata. Both must retain the historical payload name.
  for (const bool paimon : {false, true}) {
    SCOPED_TRACE(paimon ? "Paimon stored partition" : "Iceberg metadata partition");
    auto id = maker.flatVector<int64_t>({1, 2});
    auto region = maker.flatVector<sdk::StringView>({sdk::StringView("east"), sdk::StringView("east")});
    auto payload = maker.flatVector<sdk::StringView>({sdk::StringView("first"), sdk::StringView("second")});
    auto quantity = maker.flatVector<int32_t>({-7, 42});
    auto physical = paimon ? maker.rowVector({"id", "region", "payload", "quantity"},
        {id, region, payload, quantity}) : maker.rowVector({"id", "payload", "quantity"},
        {id, payload, quantity});
    const auto path = (directory / (paimon ? "paimon.parquet" : "iceberg.parquet")).string();
    writeParquet(path, physical, *root, *pool);
    split::SplitConfig original;
    original.connector_id = paimon ? "paimon" : "iceberg";
    original.file_path = path;
    original.file_format = split::FileFormatType::PARQUET;
    original.length = static_cast<int64_t>(std::filesystem::file_size(path));
    if (paimon) {
      original.paimon.emplace().snapshot_id = 1;
      original.paimon->partition_values = {{"region", "east"}};
    } else {
      original.iceberg.emplace().snapshot_id = 1;
      original.iceberg->data_file_size_bytes = original.length;
      original.partition_values = {{"region", "east"}};
    }
    original.column_mappings = {{1, 1, "region", "region"},
        {2, 2, "payload", "content"}, {3, 3, "quantity", "quantity"}, {0, 0, "id", "id"}};
    original.type_promotions = {{3, "INTEGER", "BIGINT", "quantity"}};
    PangrovaVeloxDataSource source(pool.get(), logical, logical);
    auto budget = std::make_shared<resource::TaskObjectReadBudget>(64 * original.length);
    source.setReadBudget(budget);
    source.addSplit(std::make_shared<PangrovaConnectorSplit>(
        PangrovaVeloxConnector::kConnectorId, original));
    std::vector<std::string> actualRegion, actualContent;
    std::vector<int64_t> actualQuantity, actualIds;
    sdk::ContinueFuture future = folly::makeSemiFuture();
    for (auto batch = source.next(1, future); batch && *batch; batch = source.next(1, future)) {
      ASSERT_EQ((*batch)->type()->toString(), logical->toString());
      sdk::DecodedVector regions(*(*batch)->childAt(0)), contents(*(*batch)->childAt(1));
      sdk::DecodedVector quantities(*(*batch)->childAt(2)), ids(*(*batch)->childAt(3));
      for (sdk::vector_size_t row = 0; row < (*batch)->size(); ++row) {
        ASSERT_FALSE(regions.isNullAt(row));
        ASSERT_FALSE(contents.isNullAt(row));
        ASSERT_FALSE(quantities.isNullAt(row));
        ASSERT_FALSE(ids.isNullAt(row));
        actualRegion.push_back(regions.valueAt<sdk::StringView>(row).str());
        actualContent.push_back(contents.valueAt<sdk::StringView>(row).str());
        actualQuantity.push_back(quantities.valueAt<int64_t>(row));
        actualIds.push_back(ids.valueAt<int64_t>(row));
      }
    }
    EXPECT_EQ(actualRegion, (std::vector<std::string>{"east", "east"}));
    EXPECT_EQ(actualContent, (std::vector<std::string>{"first", "second"}));
    EXPECT_EQ(actualQuantity, (std::vector<int64_t>{-7, 42}));
    EXPECT_EQ(actualIds, (std::vector<int64_t>{1, 2}));
  }
}

TEST(ParquetRangeScanTest, PaimonMergeFiltersMemberPositionsBeforeSelectingTheLatestValue) {
  char temp[] = "/tmp/pangrova-paimon-merge-vector-XXXXXX";
  ASSERT_NE(mkdtemp(temp), nullptr);
  const std::filesystem::path directory(temp);
  auto cleanup = folly::makeGuard([&] { std::filesystem::remove_all(directory); });
  auto root = pangrova::test::testRootPool("PaimonMergeVector");
  auto pool = root->addLeafChild("scan");
  sdk::test::VectorMaker maker(pool.get());
  const auto logical = sdk::ROW({"id", "v"}, {sdk::BIGINT(), sdk::BIGINT()});
  const auto oldPath = (directory / "level-1.parquet").string();
  const auto newPath = (directory / "level-0.parquet").string();
  const std::vector<std::string> names{"id", "v", "_SEQUENCE_NUMBER", "_VALUE_KIND"};
  writeParquet(oldPath, maker.rowVector(names, {
      maker.flatVector<int64_t>({1, 2, 3, 4, 5, 6}), maker.flatVector<int64_t>({10, 20, 30, 40, 50, 60}),
      maker.flatVector<int64_t>({1, 2, 3, 4, 5, 6}), maker.flatVector<int8_t>({0, 0, 0, 0, 0, 0})}), *root, *pool);
  writeParquet(newPath, maker.rowVector(names, {
      maker.flatVector<int64_t>({2, 4}), maker.flatVector<int64_t>({22, 44}),
      maker.flatVector<int64_t>({7, 8}), maker.flatVector<int8_t>({0, 0})}), *root, *pool);

  // Paimon 2.1.1 BitmapDeletionVector serialized for positions 0 and 1.
  const std::array<uint8_t, 32> retired{
      0x00, 0x00, 0x00, 0x18, 0x5e, 0x43, 0xf2, 0xd0,
      0x3a, 0x30, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x01, 0x00, 0x10, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x01, 0x00, 0x50, 0xa7, 0x5c, 0x34};
  const auto vectorPath = (directory / "index.bin").string();
  {
    std::ofstream index(vectorPath, std::ios::binary);
    index.write(reinterpret_cast<const char*>(retired.data()), retired.size());
    ASSERT_TRUE(index.good());
  }
  auto vector = std::make_shared<protocol::v2::DeletionVectorReference>();
  vector->set_opaque_location(vectorPath);
  vector->set_byte_length(24);
  vector->set_physical_rows(6);
  vector->set_cardinality(2);
  protocol::v2::ObjectStoreExecutionBinding storage;
  storage.set_warehouse_uri(directory.string());
  storage.set_tenant_id("tenant-a");
  auto* catalog = storage.mutable_catalog();
  catalog->set_catalog_name("lake");
  catalog->set_connector_provider("paimon");
  catalog->set_catalog_incarnation_id("catalog-incarnation-1");
  catalog->set_catalog_revision(1);
  catalog->mutable_configuration_fingerprint()->set_algorithm(protocol::v2::Checksum::ALGORITHM_SHA256);
  catalog->mutable_configuration_fingerprint()->set_digest(std::string(32, 'c'));

  split::SplitConfig original;
  original.connector_id = "paimon";
  original.file_path = newPath;
  original.length = std::filesystem::file_size(newPath);
  original.storage_binding = storage.SerializeAsString();
  original.paimon_vector_deadline_epoch_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count() + 60000;
  auto& group = original.paimon.emplace();
  group.snapshot_id = 2;
  group.primary_keys = {"id"};
  group.needs_merge = true;
  group.merge_engine = "deduplicate";
  group.deletion_vectors_enabled = true;
  group.lsm_levels.resize(2);
  auto& older = group.lsm_levels[0];
  older.level = 1;
  auto& file = older.files.emplace_back();
  file.file_path = oldPath;
  file.file_size = std::filesystem::file_size(oldPath);
  file.deletion_vector = vector;
  auto& fresh = group.lsm_levels[1].files.emplace_back();
  fresh.file_path = newPath;
  fresh.file_size = std::filesystem::file_size(newPath);

  const auto scan = [&] {
    PangrovaVeloxDataSource source(pool.get(), logical, logical);
    auto budget = std::make_shared<resource::TaskObjectReadBudget>(16 * 1024 * 1024, "tenant-a");
    source.setReadBudget(budget);
    source.addSplit(std::make_shared<PangrovaConnectorSplit>(PangrovaVeloxConnector::kConnectorId, original));
    sdk::ContinueFuture future = folly::makeSemiFuture();
    std::vector<int64_t> values;
    for (auto batch = source.next(1, future); batch && *batch; batch = source.next(1, future)) {
      sdk::DecodedVector decoded(*(*batch)->childAt(1));
      for (sdk::vector_size_t row = 0; row < (*batch)->size(); ++row) values.push_back(decoded.valueAt<int64_t>(row));
    }
    EXPECT_GE(budget->completedReturnedBytes(), retired.size() + 8);
    return values;
  };
  EXPECT_EQ(scan(), (std::vector<int64_t>{22, 30, 44, 50, 60}));
  vector->set_physical_rows(7);
  try {
    (void)scan();
    FAIL() << "Paimon merge accepted a deletion vector for a different physical row count";
  } catch (const std::invalid_argument& error) {
    EXPECT_STREQ(error.what(), "Paimon merge vector differs from the Parquet footer row count");
  }
}

TEST(ParquetRangeScanTest, AdjacentRangesKeepFileGlobalDeletePositions) {
  char temp[] = "/tmp/pangrova-parquet-ranges-XXXXXX";
  ASSERT_NE(mkdtemp(temp), nullptr);
  const std::filesystem::path directory(temp);
  auto cleanup = folly::makeGuard([&] { std::filesystem::remove_all(directory); });
  const auto dataPath = (directory / "range.parquet").string();
  const auto deletePath = (directory / "delete.parquet").string();
  auto root = pangrova::test::testRootPool("ParquetRangeScan");
  auto pool = root->addLeafChild("file");
  sdk::test::VectorMaker maker(pool.get());
  const std::string payload(256 * 1024, 'x');
  auto data = maker.rowVector({"id", "payload"}, {
      maker.flatVector<int64_t>({10, 11, 12, 20, 21, 22}),
      maker.flatVector<sdk::StringView>(std::vector<sdk::StringView>(6, sdk::StringView(payload)))});
  writeParquet(dataPath, data, *root, *pool);
  writeParquet(deletePath, maker.rowVector({"file_path", "pos"}, {
      maker.flatVector<sdk::StringView>({sdk::StringView(dataPath), sdk::StringView(dataPath)}),
      maker.flatVector<int64_t>({1, 4})}), *root, *pool);

  sdk::parquet::ParquetReader metadata(
      std::make_unique<sdk::dwio::common::BufferedInput>(
          std::make_shared<sdk::LocalReadFile>(dataPath), *pool),
      sdk::dwio::common::ReaderOptions(pool.get()));
  const auto file = metadata.fileMetaData();
  ASSERT_EQ(file.numRowGroups(), 2);
  const auto group = file.rowGroup(1);
  const auto column = group.columnChunk(0);
  const auto boundary = group.hasFileOffset() && group.fileOffset() != 0
      ? group.fileOffset()
      : column.hasDictionaryPageOffset() ? column.dictionaryPageOffset() : column.dataPageOffset();
  const auto size = static_cast<int64_t>(std::filesystem::file_size(dataPath));
  ASSERT_GT(boundary, 0);
  ASSERT_LT(boundary, size);

  auto read = [&](int64_t start, int64_t length, bool inject = false) {
    PangrovaVeloxDataSource source(pool.get(), data->rowType(), data->rowType());
    if (inject) {
      source.addDynamicFilter(0, std::make_shared<sdk::common::BigintRange>(20, 22, false));
    }
    auto budget = std::make_shared<resource::TaskObjectReadBudget>(std::numeric_limits<uint64_t>::max());
    source.setReadBudget(budget);
    split::SplitConfig split;
    split.file_path = dataPath;
    split.file_format = split::FileFormatType::PARQUET;
    split.start_offset = start;
    split.length = length;
    split.iceberg.emplace().delete_files.push_back({
        .file_path = deletePath, .delete_type = "position"});
    source.addSplit(std::make_shared<PangrovaConnectorSplit>(
        PangrovaVeloxConnector::kConnectorId, split));
    std::vector<int64_t> ids;
    sdk::ContinueFuture future = folly::makeSemiFuture();
    for (auto batch = source.next(2, future); batch && *batch; batch = source.next(2, future)) {
      sdk::DecodedVector decoded(*(*batch)->childAt(0));
      (*batch)->childAt(1)->loadedVector();
      for (sdk::vector_size_t row = 0; row < (*batch)->size(); ++row) {
        ids.push_back(decoded.valueAt<int64_t>(row));
      }
    }
    if (inject) {
      EXPECT_EQ(metric(source.getRuntimeStats(), "pangrovaDwioReaderFilterUpdates"), 0);
    }
    return std::pair{std::move(ids), budget->requestedBytes()};
  };

  const auto left = read(0, boundary);
  const auto right = read(boundary, size - boundary);
  EXPECT_EQ(left.first, (std::vector<int64_t>{10, 12}));
  EXPECT_EQ(right.first, (std::vector<int64_t>{20, 22}));
  EXPECT_LT(left.second, static_cast<uint64_t>(size));
  EXPECT_LT(right.second, static_cast<uint64_t>(size));
  RecordProperty("object_bytes", std::to_string(size));
  RecordProperty("left_requested_bytes", std::to_string(left.second));
  RecordProperty("right_requested_bytes", std::to_string(right.second));
  EXPECT_EQ(read(0, size).first, (std::vector<int64_t>{10, 12, 20, 22}));
  EXPECT_EQ(read(0, size, true).first, (std::vector<int64_t>{20, 22}));
  EXPECT_TRUE(read(size - 1, 1).first.empty());
  EXPECT_THROW(read(boundary, size), std::runtime_error);
}

TEST(ParquetRangeScanTest, RunningScanAppliesLatePredicateToOnlySubsequentBatches) {
  char temp[] = "/tmp/pangrova-parquet-late-filter-XXXXXX";
  ASSERT_NE(mkdtemp(temp), nullptr);
  const std::filesystem::path directory(temp);
  auto cleanup = folly::makeGuard([&] { std::filesystem::remove_all(directory); });
  const auto path = (directory / "scan.parquet").string();
  auto root = pangrova::test::testRootPool("ParquetLateRuntimeFilter");
  auto pool = root->addLeafChild("scan");
  sdk::test::VectorMaker maker(pool.get());
  auto data = maker.rowVector({"id"}, {maker.flatVector<int64_t>({10, 11, 12, 20, 21, 22})});
  writeParquet(path, data, *root, *pool);

  auto read = [&](bool inject) {
    const std::string task = inject ? "late-parquet-probe" : "baseline-parquet-probe";
    const std::string scan = "node_0";
    auto& registry = PendingFilterRegistry::instance();
    auto remove = folly::makeGuard([&] { registry.remove(task); });
    PangrovaVeloxDataSource source(pool.get(), data->rowType(), data->rowType(), task, scan);
    split::SplitConfig split;
    split.file_path = path;
    split.file_format = split::FileFormatType::PARQUET;
    split.length = static_cast<int64_t>(std::filesystem::file_size(path));
    source.addSplit(std::make_shared<PangrovaConnectorSplit>(
        PangrovaVeloxConnector::kConnectorId, split));

    std::vector<int64_t> ids;
    size_t batches = 0;
    sdk::ContinueFuture future = folly::makeSemiFuture();
    for (auto batch = source.next(2, future); batch && *batch; batch = source.next(2, future)) {
      sdk::DecodedVector decoded(*(*batch)->childAt(0));
      for (sdk::vector_size_t row = 0; row < (*batch)->size(); ++row) {
        ids.push_back(decoded.valueAt<int64_t>(row));
      }
      EXPECT_GT(source.estimatedRowSize(), 0);
      if (++batches == 1 && inject) {
        EXPECT_EQ(ids, (std::vector<int64_t>{10, 11}));
        registry.push(task, scan, 0, std::make_shared<sdk::common::BigintRange>(20, 21, false));
      }
    }
    const auto stats = source.getRuntimeStats();
    EXPECT_EQ(source.getCompletedRows(), 6);
    EXPECT_EQ(metric(stats, "pangrovaDwioLateFilterRefreshes"), inject ? 1 : 0);
    EXPECT_EQ(metric(stats, "pangrovaDwioReaderFilteredRows"), inject ? 2 : 0);
    EXPECT_EQ(metric(stats, "pangrovaDwioReaderFilterUpdates"), inject ? 1 : 0);
    // Pinned Parquet resets active column decoders, not the enumerated row
    // groups. A late predicate must not inflate the row-group skip metric.
    EXPECT_EQ(metric(stats, "skippedStrides"), 0);
    EXPECT_EQ(metric(stats, "processedStrides"), 2);
    return ids;
  };

  EXPECT_EQ(read(false), (std::vector<int64_t>{10, 11, 12, 20, 21, 22}));
  EXPECT_EQ(read(true), (std::vector<int64_t>{10, 11, 20, 21}));
}

TEST(ParquetRangeScanTest, WholeIcebergParquetFileHasStableUniquePhysicalLocators) {
  char temp[] = "/tmp/pangrova-parquet-locators-XXXXXX";
  ASSERT_NE(mkdtemp(temp), nullptr);
  const std::filesystem::path directory(temp);
  auto cleanup = folly::makeGuard([&] { std::filesystem::remove_all(directory); });
  const auto path = (directory / "scan.parquet").string();
  auto root = pangrova::test::testRootPool("ParquetStablePhysicalLocators");
  auto pool = root->addLeafChild("scan");
  sdk::test::VectorMaker maker(pool.get());
  auto data = maker.rowVector({"id"}, {maker.flatVector<int64_t>({12, 2, 90, 4, 41, 1})});
  writeParquet(path, data, *root, *pool);  // Two physical Parquet row groups.
  const auto output = sdk::ROW({std::string(kPhysicalRowPositionColumnName), "id"},
      {sdk::BIGINT(), sdk::BIGINT()});
  const auto size = static_cast<int64_t>(std::filesystem::file_size(path));

  auto read = [&](uint64_t batchRows) {
    PangrovaVeloxDataSource source(pool.get(), output, output);
    source.setReadBudget(std::make_shared<resource::TaskObjectReadBudget>(std::numeric_limits<uint64_t>::max()));
    split::SplitConfig split;
    split.file_path = path;
    split.file_format = split::FileFormatType::PARQUET;
    split.start_offset = 0;
    split.length = size;
    split.iceberg.emplace();
    source.addSplit(std::make_shared<PangrovaConnectorSplit>(
        PangrovaVeloxConnector::kConnectorId, split));
    std::vector<std::pair<int64_t, int64_t>> result;
    sdk::ContinueFuture future = folly::makeSemiFuture();
    for (auto batch = source.next(batchRows, future); batch && *batch; batch = source.next(batchRows, future)) {
      sdk::DecodedVector locator(*(*batch)->childAt(0));
      sdk::DecodedVector ids(*(*batch)->childAt(1));
      for (sdk::vector_size_t row = 0; row < (*batch)->size(); ++row) {
        EXPECT_FALSE(locator.isNullAt(row));
        result.emplace_back(locator.valueAt<int64_t>(row), ids.valueAt<int64_t>(row));
      }
    }
    return result;
  };
  const std::vector<std::pair<int64_t, int64_t>> expected{{0, 12}, {1, 2}, {2, 90}, {3, 4}, {4, 41}, {5, 1}};
  EXPECT_EQ(read(1), expected);
  EXPECT_EQ(read(4), expected);
}


TEST(ParquetRangeScanTest, PhysicalLocatorsSurviveProjectionOrderRangesAndDeletes) {
  char temp[] = "/tmp/pangrova-parquet-projections-XXXXXX";
  ASSERT_NE(mkdtemp(temp), nullptr);
  const std::filesystem::path directory(temp);
  auto cleanup = folly::makeGuard([&] { std::filesystem::remove_all(directory); });
  const auto path = (directory / "scan.parquet").string();
  const auto deletePath = (directory / "delete.parquet").string();
  auto root = pangrova::test::testRootPool("ParquetPhysicalLocatorProjection");
  auto pool = root->addLeafChild("scan");
  sdk::test::VectorMaker maker(pool.get());
  const std::vector<int64_t> ids{12, 2, 90, 4, 41, 1};
  const std::vector<int64_t> weights{100, 101, 102, 103, 104, 105};
  auto data = maker.rowVector({"id", "weight"}, {
      maker.flatVector<int64_t>(ids), maker.flatVector<int64_t>(weights)});
  writeParquet(path, data, *root, *pool);
  writeParquet(deletePath, maker.rowVector({"file_path", "pos"}, {
      maker.flatVector<sdk::StringView>({sdk::StringView(path), sdk::StringView(path)}),
      maker.flatVector<int64_t>({1, 4})}), *root, *pool);

  sdk::parquet::ParquetReader metadata(
      std::make_unique<sdk::dwio::common::BufferedInput>(
          std::make_shared<sdk::LocalReadFile>(path), *pool),
      sdk::dwio::common::ReaderOptions(pool.get()));
  const auto file = metadata.fileMetaData();
  ASSERT_EQ(file.numRowGroups(), 2);
  const auto group = file.rowGroup(1);
  const auto column = group.columnChunk(0);
  const auto boundary = group.hasFileOffset() && group.fileOffset() != 0
      ? group.fileOffset()
      : column.hasDictionaryPageOffset() ? column.dictionaryPageOffset() : column.dataPageOffset();
  const auto size = static_cast<int64_t>(std::filesystem::file_size(path));
  ASSERT_GT(boundary, 0);
  ASSERT_LT(boundary, size);

  auto read = [&](const sdk::RowTypePtr& projection, int64_t start, int64_t length,
                  uint64_t batchRows, bool filter, std::shared_ptr<const split::RetrievalCandidateRows> candidates = {}) {
    PangrovaVeloxDataSource source(pool.get(), projection, data->rowType());
    source.setReadBudget(std::make_shared<resource::TaskObjectReadBudget>(
        std::numeric_limits<uint64_t>::max()));
    if (filter) {
      source.addDynamicFilter(projection->getChildIdx("id"),
          std::make_shared<sdk::common::BigintRange>(4, 90, false));
    }
    split::SplitConfig split;
    split.file_path = path;
    split.file_format = split::FileFormatType::PARQUET;
    split.retrieval_candidates = std::move(candidates);
    split.start_offset = start;
    split.length = length;
    split.iceberg.emplace().delete_files.push_back({
        .file_path = deletePath, .delete_type = "position"});
    source.addSplit(std::make_shared<PangrovaConnectorSplit>(
        PangrovaVeloxConnector::kConnectorId, split));
    std::vector<std::vector<int64_t>> values;
    sdk::ContinueFuture future = folly::makeSemiFuture();
    for (auto batch = source.next(batchRows, future); batch && *batch;
         batch = source.next(batchRows, future)) {
      EXPECT_EQ((*batch)->type()->asRow().names(), projection->names());
      if ((*batch)->childrenSize() != projection->size()) {
        throw std::runtime_error("Parquet projection returned an unexpected number of fields");
      }
      const auto base = values.size();
      values.resize(base + (*batch)->size(), std::vector<int64_t>(projection->size()));
      for (size_t channel = 0; channel < projection->size(); ++channel) {
        sdk::DecodedVector decoded(*(*batch)->childAt(channel));
        for (sdk::vector_size_t row = 0; row < (*batch)->size(); ++row) {
          EXPECT_FALSE(decoded.isNullAt(row));
          values[base + row][channel] = decoded.valueAt<int64_t>(row);
        }
      }
    }
    if (filter) {
      EXPECT_EQ(metric(source.getRuntimeStats(), "pangrovaDwioReaderFilterUpdates"), 0);
    }
    return values;
  };

  const std::string locator(kPhysicalRowPositionColumnName);
  const std::vector<sdk::RowTypePtr> projections{
      sdk::ROW({locator, "id", "weight"}, {sdk::BIGINT(), sdk::BIGINT(), sdk::BIGINT()}),
      sdk::ROW({"id", locator, "weight"}, {sdk::BIGINT(), sdk::BIGINT(), sdk::BIGINT()}),
      sdk::ROW({"id", "weight", locator}, {sdk::BIGINT(), sdk::BIGINT(), sdk::BIGINT()}),
      sdk::ROW({locator}, {sdk::BIGINT()})};
  auto expected = [&](const sdk::RowTypePtr& projection, const std::vector<int64_t>& positions) {
    std::vector<std::vector<int64_t>> values;
    for (const auto position : positions) {
      std::vector<int64_t> row;
      for (const auto& name : projection->names()) {
        if (name == locator) row.push_back(position);
        else if (name == "id") row.push_back(ids.at(position));
        else if (name == "weight") row.push_back(weights.at(position));
      }
      values.push_back(std::move(row));
    }
    return values;
  };
  for (const auto& projection : projections) {
    const auto visible = expected(projection, {0, 2, 3, 5});
    EXPECT_EQ(read(projection, 0, size, 1, false), visible);
    EXPECT_EQ(read(projection, 0, size, 4, false), visible);
    auto adjacent = read(projection, 0, boundary, 2, false);
    const auto right = read(projection, boundary, size - boundary, 2, false);
    adjacent.insert(adjacent.end(), right.begin(), right.end());
    EXPECT_EQ(adjacent, visible);

    const auto candidates = std::make_shared<const split::RetrievalCandidateRows>(std::vector<uint64_t>{0, 5});
    const auto selected = read(projection, 0, size, 4, false, candidates);
    EXPECT_EQ(selected, expected(projection, {0, 5}));
    auto ranged = read(projection, 0, boundary, 1, false, candidates);
    const auto last = read(projection, boundary, size - boundary, 1, false, candidates);
    ranged.insert(ranged.end(), last.begin(), last.end());
    EXPECT_EQ(ranged, selected);
    if (projection->containsChild("id")) {
      EXPECT_EQ(read(projection, 0, size, 4, true), expected(projection, {0, 2, 3}));
    }
  }
}

TEST(ParquetRangeScanTest, EarlyDynamicFilterSkipsRealRowGroupsAndPreservesStatisticsAcrossSplits) {
  char temp[] = "/tmp/pangrova-parquet-early-filter-XXXXXX";
  ASSERT_NE(mkdtemp(temp), nullptr);
  const std::filesystem::path directory(temp);
  auto cleanup = folly::makeGuard([&] { std::filesystem::remove_all(directory); });
  auto root = pangrova::test::testRootPool("ParquetEarlyRuntimeFilter");
  auto pool = root->addLeafChild("scan");
  sdk::test::VectorMaker maker(pool.get());
  const std::string payload(256 * 1024, 'x');
  // A sparse projection avoids the SDK whole-file preload threshold and
  // proves skipped row groups reduce actual backend calls, not just output.
  auto data = maker.rowVector({"id", "payload", "unused1", "unused2"}, {
      maker.flatVector<int64_t>({10, 11, 12, 20, 21, 22}),
      maker.flatVector<sdk::StringView>(
          std::vector<sdk::StringView>(6, sdk::StringView(payload))),
      maker.flatVector<int64_t>({0, 0, 0, 0, 0, 0}),
      maker.flatVector<int64_t>({1, 1, 1, 1, 1, 1})});
  const auto projected = sdk::ROW({"id", "payload"}, {sdk::BIGINT(), sdk::VARCHAR()});
  const auto baselinePath = (directory / "baseline.parquet").string();
  const auto filteredPath = (directory / "filtered.parquet").string();
  const auto repeatedPath = (directory / "repeated.parquet").string();
  for (const auto& path : {baselinePath, filteredPath, repeatedPath}) {
    writeParquet(path, data, *root, *pool);
  }

  auto drain = [&](PangrovaVeloxDataSource& source, const std::string& path) {
    split::SplitConfig split;
    split.file_path = path;
    split.file_format = split::FileFormatType::PARQUET;
    split.length = static_cast<int64_t>(std::filesystem::file_size(path));
    source.addSplit(std::make_shared<PangrovaConnectorSplit>(
        PangrovaVeloxConnector::kConnectorId, split));
    EXPECT_EQ(source.estimatedRowSize(), sdk::connector::DataSource::kUnknownRowSize);
    std::vector<int64_t> ids;
    sdk::ContinueFuture future = folly::makeSemiFuture();
    for (auto batch = source.next(2, future); batch && *batch; batch = source.next(2, future)) {
      sdk::DecodedVector decoded(*(*batch)->childAt(0));
      // Force actual payload loads, so requested bytes measure the real
      // selected row-group work, not only the projected key column.
      (*batch)->childAt(1)->loadedVector();
      for (sdk::vector_size_t row = 0; row < (*batch)->size(); ++row) {
        ids.push_back(decoded.valueAt<int64_t>(row));
      }
      EXPECT_EQ(source.estimatedRowSize(), sdk::connector::DataSource::kUnknownRowSize);
    }
    EXPECT_EQ(source.estimatedRowSize(), sdk::connector::DataSource::kUnknownRowSize);
    return ids;
  };

  auto baselineBudget = std::make_shared<resource::TaskObjectReadBudget>(
      std::numeric_limits<uint64_t>::max());
  PangrovaVeloxDataSource baseline(pool.get(), projected, data->rowType());
  baseline.setReadBudget(baselineBudget);
  EXPECT_EQ(drain(baseline, baselinePath), (std::vector<int64_t>{10, 11, 12, 20, 21, 22}));
  EXPECT_EQ(baseline.getCompletedRows(), 6);
  EXPECT_EQ(metric(baseline.getRuntimeStats(), "processedStrides"), 2);

  auto budget = std::make_shared<resource::TaskObjectReadBudget>(
      std::numeric_limits<uint64_t>::max());
  PangrovaVeloxDataSource filtered(pool.get(), projected, data->rowType());
  filtered.setReadBudget(budget);
  filtered.addDynamicFilter(0, std::make_shared<sdk::common::BigintRange>(20, 22, false));
  EXPECT_EQ(drain(filtered, filteredPath), (std::vector<int64_t>{20, 21, 22}));
  EXPECT_EQ(filtered.getCompletedRows(), 3);
  const auto first = filtered.getRuntimeStats();
  EXPECT_EQ(metric(first, "skippedStrides"), 1);
  EXPECT_EQ(metric(first, "processedStrides"), 1);
  EXPECT_EQ(metric(first, "pangrovaDwioReaderFilterUpdates"), 1);
  EXPECT_LT(budget->requestedBytes(), baselineBudget->requestedBytes());
  RecordProperty("baseline_requested_bytes", std::to_string(baselineBudget->requestedBytes()));
  RecordProperty("filtered_requested_bytes", std::to_string(budget->requestedBytes()));

  EXPECT_EQ(drain(filtered, repeatedPath), (std::vector<int64_t>{20, 21, 22}));
  EXPECT_EQ(filtered.getCompletedRows(), 6);
  const auto repeated = filtered.getRuntimeStats();
  EXPECT_EQ(metric(repeated, "skippedStrides"), 2);
  EXPECT_EQ(metric(repeated, "processedStrides"), 2);
  EXPECT_EQ(metric(repeated, "pangrovaDwioReaderFilterUpdates"), 2);
  EXPECT_EQ(metric(filtered.getRuntimeStats(), "skippedStrides"), 2);
}

TEST(ParquetRangeScanTest, DynamicRangeIntersectsStaticRangeAndCustomBloomStaysResidual) {
  char temp[] = "/tmp/pangrova-parquet-filter-intersection-XXXXXX";
  ASSERT_NE(mkdtemp(temp), nullptr);
  const std::filesystem::path directory(temp);
  auto cleanup = folly::makeGuard([&] { std::filesystem::remove_all(directory); });
  auto root = pangrova::test::testRootPool("ParquetFilterIntersection");
  auto pool = root->addLeafChild("scan");
  sdk::test::VectorMaker maker(pool.get());
  auto data = maker.rowVector({"id"}, {maker.flatVector<int64_t>({10, 11, 12, 20, 21, 22})});
  const auto path = (directory / "filter.parquet").string();
  writeParquet(path, data, *root, *pool);
  auto drain = [&](PangrovaVeloxDataSource& source) {
    split::SplitConfig split;
    split.file_path = path;
    split.file_format = split::FileFormatType::PARQUET;
    split.length = static_cast<int64_t>(std::filesystem::file_size(path));
    source.addSplit(std::make_shared<PangrovaConnectorSplit>(
        PangrovaVeloxConnector::kConnectorId, split));
    std::vector<int64_t> ids;
    sdk::ContinueFuture future = folly::makeSemiFuture();
    for (auto batch = source.next(2, future); batch && *batch; batch = source.next(2, future)) {
      sdk::DecodedVector decoded(*(*batch)->childAt(0));
      for (sdk::vector_size_t row = 0; row < (*batch)->size(); ++row) ids.push_back(decoded.valueAt<int64_t>(row));
    }
    return ids;
  };
  auto predicate = std::make_shared<sdk::core::CallTypedExpr>(
      sdk::BOOLEAN(), std::vector<sdk::core::TypedExprPtr>{
          std::make_shared<sdk::core::FieldAccessTypedExpr>(sdk::BIGINT(), "id"),
          std::make_shared<sdk::core::ConstantTypedExpr>(sdk::BIGINT(), sdk::variant(int64_t{21}))},
      "lte");
  PangrovaVeloxDataSource intersect(pool.get(), data->rowType(), data->rowType(),
      "", "", predicate);
  intersect.addDynamicFilter(0, std::make_shared<sdk::common::BigintRange>(20, 22, false));
  EXPECT_EQ(drain(intersect), (std::vector<int64_t>{20, 21}));
  EXPECT_EQ(metric(intersect.getRuntimeStats(), "skippedStrides"), 1);
  EXPECT_EQ(metric(intersect.getRuntimeStats(), "pangrovaDwioReaderFilterUpdates"), 1);

  // Valid Pangrova SBBF with no bits set: it is NOT Velox's concrete Bloom
  // filter even though its enum is kBigintValuesUsingBloomFilter. Do not let
  // DWIO or SDK merge dispatch downcast it. Residual evaluation must reject
  // all logical rows without claiming row-group savings.
  std::string serialized(16 + 32, '\0');
  serialized[0] = 'S';
  serialized[1] = 'B';
  serialized[2] = 'B';
  serialized[3] = 'F';
  serialized[7] = 1;
  serialized[11] = 1;
  namespace proto = pangrova::protocol::v2;
  proto::RuntimeFilter entry;
  entry.set_column_name("id");
  entry.set_scope(proto::RUNTIME_FILTER_SCOPE_ROW_FILTER);
  auto* bloom = entry.mutable_bloom();
  bloom->set_algorithm("SBBF");
  bloom->set_serialized_filter(serialized);
  bloom->set_value_encoding(proto::VALUE_ENCODING_INT64_LE);
  auto custom = convertDynamicFilterEntry(entry);
  ASSERT_NE(custom, nullptr);
  EXPECT_FALSE(custom->testInt64(10));
  PangrovaVeloxDataSource residual(pool.get(), data->rowType(), data->rowType());
  residual.addDynamicFilter(0, std::shared_ptr<sdk::common::Filter>(std::move(custom)));
  EXPECT_TRUE(drain(residual).empty());
  EXPECT_EQ(residual.getCompletedRows(), 6);
  EXPECT_EQ(metric(residual.getRuntimeStats(), "pangrovaDwioReaderFilterUpdates"), 0);
  EXPECT_EQ(metric(residual.getRuntimeStats(), "skippedStrides"), 0);
}

TEST(ParquetRangeScanTest, AssignedJoinUsesLatestCompleteFilterAndNullSemantics) {
  char temp[] = "/tmp/pangrova-parquet-join-filter-XXXXXX";
  ASSERT_NE(mkdtemp(temp), nullptr);
  const std::filesystem::path directory(temp);
  auto cleanup = folly::makeGuard([&] { std::filesystem::remove_all(directory); });
  auto root = pangrova::test::testRootPool("ParquetAssignedJoinFilter");
  auto pool = root->addLeafChild("scan");
  sdk::test::VectorMaker maker(pool.get());
  const auto data = maker.rowVector({"id"}, {maker.flatVectorNullable<int64_t>(
      {std::nullopt, 10, 11, 20, 21, 22})});
  const auto path = (directory / "join.parquet").string();
  writeParquet(path, data, *root, *pool);
  const auto alias = sdk::ROW({"probe_key"}, {sdk::BIGINT()});
  auto native = std::make_unique<PangrovaVeloxDataSource>(
      pool.get(), data->rowType(), data->rowType());
  ColumnAssignmentDataSource source(std::move(native), alias, data->rowType());
  // Velox publishes a complete merged filter per output ordinal. Updating
  // before opening a split need not preserve the older, wider allocation.
  source.addDynamicFilter(0, std::make_shared<sdk::common::BigintRange>(10, 22, true));
  source.addDynamicFilter(0, std::make_shared<sdk::common::BigintRange>(20, 21, false));

  split::SplitConfig split;
  split.file_path = path;
  split.file_format = split::FileFormatType::PARQUET;
  split.length = static_cast<int64_t>(std::filesystem::file_size(path));
  source.addSplit(std::make_shared<PangrovaConnectorSplit>(
      PangrovaVeloxConnector::kConnectorId, split));
  std::vector<int64_t> ids;
  sdk::ContinueFuture future = folly::makeSemiFuture();
  for (auto batch = source.next(2, future); batch && *batch; batch = source.next(2, future)) {
    EXPECT_EQ((*batch)->type()->asRow().nameOf(0), "probe_key");
    sdk::DecodedVector decoded(*(*batch)->childAt(0));
    for (sdk::vector_size_t row = 0; row < (*batch)->size(); ++row) {
      EXPECT_FALSE(decoded.isNullAt(row));
      ids.push_back(decoded.valueAt<int64_t>(row));
    }
  }
  EXPECT_EQ(ids, (std::vector<int64_t>{20, 21}));
  EXPECT_EQ(metric(source.getRuntimeStats(), "pangrovaDwioReaderFilterUpdates"), 1);
  EXPECT_EQ(metric(source.getRuntimeStats(), "skippedStrides"), 1);
  EXPECT_FALSE(source.allPrefetchIssued());
}

}  // namespace
}  // namespace pangrova::velox::test
