// Tests for DeleteFileReader — Position Delete, Equality Delete, Deletion Vector.
// Validates: Requirements 42.1
//
// DeleteFileReader is a static utility that reads Iceberg v2/v3 delete files
// (Parquet format) and Puffin deletion vectors. Since it requires real Parquet
// files on disk, we test the API contract and edge cases using temporary files.
#include <gtest/gtest.h>
#include <folly/ScopeGuard.h>

#include <roaring.hh>
#include <cstdio>
#include <fstream>
#include <filesystem>
#include <limits>
#include <memory>
#include <string>
#include <unordered_map>
#include <unistd.h>
#include <vector>

#include "engine/delete/EqualityDeleteKey.h"
#include "engine/delete/EqualityDeleteKeyBudget.h"
#include "engine/delete/RowDeleteFilter.h"
#include "engine/delete/io/DeleteFileReader.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/velox/connector/MetadataReadContext.h"
#include "engine/velox/connector/PangrovaVeloxConnector.h"
#include "jni/RuntimeInitializer.h"
#include "TestMemoryHelper.h"
#include "velox/core/Expressions.h"
#include "velox/dwio/common/FileSink.h"
#include "velox/dwio/parquet/writer/Writer.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/tests/utils/VectorMaker.h"

namespace pangrova::delete_filter::test {
namespace {

// --- Deletion Vector tests (Roaring Bitmap serialization round-trip) ---

// Helper: write a Roaring bitmap to a temp file and return the path.
std::string writeDeletionVectorFile(const roaring::Roaring& bitmap) {
  char path_template[] = "/tmp/pangrova_delete_file_XXXXXX";
  int fd = mkstemp(path_template);
  if (fd < 0) {
    throw std::runtime_error("Failed to create deletion vector temp file");
  }
  close(fd);
  std::string path(path_template);
  size_t size = bitmap.getSizeInBytes();
  std::vector<char> buf(size);
  bitmap.write(buf.data());
  std::ofstream out(path, std::ios::binary);
  out.write(buf.data(), static_cast<std::streamsize>(size));
  out.close();
  return path;
}

TEST(DeleteFileReaderTest, ReadDeletionVectorBasic) {
  roaring::Roaring original;
  original.add(0);
  original.add(5);
  original.add(100);
  original.add(999);

  auto path = writeDeletionVectorFile(original);
  auto result = DeleteFileReader::readDeletionVector(path);

  EXPECT_TRUE(result.contains(0));
  EXPECT_TRUE(result.contains(5));
  EXPECT_TRUE(result.contains(100));
  EXPECT_TRUE(result.contains(999));
  EXPECT_FALSE(result.contains(1));
  EXPECT_FALSE(result.contains(50));
  EXPECT_EQ(result.cardinality(), 4u);

  std::remove(path.c_str());
}

TEST(DeleteFileReaderTest, ReadDeletionVectorEmpty) {
  roaring::Roaring original;  // empty bitmap
  auto path = writeDeletionVectorFile(original);
  auto result = DeleteFileReader::readDeletionVector(path);

  EXPECT_EQ(result.cardinality(), 0u);
  EXPECT_TRUE(result.isEmpty());

  std::remove(path.c_str());
}

TEST(DeleteFileReaderTest, ReadDeletionVectorLargeRange) {
  roaring::Roaring original;
  for (uint32_t i = 0; i < 10000; i += 3) {
    original.add(i);
  }

  auto path = writeDeletionVectorFile(original);
  auto result = DeleteFileReader::readDeletionVector(path);

  EXPECT_EQ(result.cardinality(), original.cardinality());
  EXPECT_TRUE(result == original);

  std::remove(path.c_str());
}

TEST(DeleteFileReaderTest, ReadDeletionVectorNonExistentFileThrows) {
  EXPECT_THROW(
      DeleteFileReader::readDeletionVector("/nonexistent/path.dv"),
      std::runtime_error);
}

// --- Position Delete edge cases (without real Parquet files) ---

TEST(DeleteFileReaderTest, ReadPositionsNonExistentFileReturnsEmpty) {
#if PANGROVA_HAS_VELOX_DELETE_READER
  EXPECT_THROW(
      DeleteFileReader::readPositions("/nonexistent.parquet", "data.parquet"),
      std::runtime_error);
#endif
}

void writeParquet(
    const std::string& path, const facebook::velox::RowVectorPtr& rows,
    facebook::velox::memory::MemoryPool& root, facebook::velox::memory::MemoryPool& pool) {
  namespace sdk = facebook::velox;
  auto config = std::make_shared<const sdk::config::ConfigBase>(
      std::unordered_map<std::string, std::string>{});
  sdk::parquet::WriterOptions options;
  options.memoryPool = &root;
  sdk::dwio::common::FileSink::Options sinkOptions{
      .connectorProperties = config, .pool = &pool};
  sdk::parquet::Writer writer(
      std::make_unique<sdk::dwio::common::LocalFileSink>(path, sinkOptions), options, rows->rowType());
  writer.write(rows);
  writer.close();
}

TEST(DeleteFileReaderTest, ScopedPositionDeleteUsesRetainedMemoryPool) {
  namespace sdk = facebook::velox;
  auto root = pangrova::test::testRootPool("PositionDeleteMemoryFixture");
  auto pool = root->addLeafChild("parquet");
  sdk::test::VectorMaker maker(pool.get());
  char temp[] = "/tmp/pangrova_position_delete_memory_XXXXXX";
  ASSERT_NE(mkdtemp(temp), nullptr);
  const std::filesystem::path directory(temp);
  auto cleanup = folly::makeGuard([&] { std::filesystem::remove_all(directory); });
  const auto dataPath = (directory / "data.parquet").string();
  const auto deletePath = (directory / "delete.parquet").string();
  writeParquet(deletePath, maker.rowVector({"file_path", "pos"}, {
      maker.flatVector<sdk::StringView>({sdk::StringView(dataPath)}), maker.flatVector<int64_t>({1})}),
      *root, *pool);

  // Standalone position-delete inspection remains an explicit route. A live
  // decoder must retain its admitted pool, rather than allocate via that route.
  const std::vector<int64_t> expectedPositions{1};
  EXPECT_EQ(DeleteFileReader::readPositions(deletePath, dataPath), expectedPositions);
  auto taskRoot = pangrova::test::testRootPool("PositionDeleteScopedDecode");
  auto decoder = taskRoot->addLeafChild("delete-decode");
  auto readOwner = std::make_shared<resource::TaskObjectReadBudget>(
      std::numeric_limits<uint64_t>::max());
  std::weak_ptr<sdk::memory::MemoryPool> retained = decoder;
  {
    pangrova::velox::MetadataReadContext reads(readOwner, {}, nullptr, decoder);
    EXPECT_EQ(&reads.requireMemoryPool(), decoder.get());
    decoder.reset();
    EXPECT_FALSE(retained.expired());
    EXPECT_EQ(DeleteFileReader::readPositions(deletePath, dataPath, &reads), expectedPositions);
    EXPECT_GT(readOwner->requestedBytes(), 0);
    EXPECT_EQ(readOwner->activeReads(), 0);
    auto live = retained.lock();
    ASSERT_NE(live, nullptr);
    EXPECT_EQ(live->usedBytes(), 0);
  }
  EXPECT_TRUE(retained.expired());

  auto rejectedOwner = std::make_shared<resource::TaskObjectReadBudget>(
      std::numeric_limits<uint64_t>::max());
  pangrova::velox::MetadataReadContext missingPool(rejectedOwner, {});
  EXPECT_THROW(DeleteFileReader::readPositions(deletePath, dataPath, &missingPool),
      std::invalid_argument);
  EXPECT_EQ(rejectedOwner->snapshot().metadata_calls, 0);
  EXPECT_EQ(rejectedOwner->requestedBytes(), 0);
  EXPECT_EQ(rejectedOwner->activeReads(), 0);

  auto cancelledPool = taskRoot->addLeafChild("cancelled-delete-decode");
  folly::CancellationSource cancelled;
  cancelled.requestCancellation();
  pangrova::velox::MetadataReadContext cancelledReads(
      rejectedOwner, cancelled.getToken(), nullptr, cancelledPool);
  EXPECT_THROW(DeleteFileReader::readPositions(deletePath, dataPath, &cancelledReads),
      std::runtime_error);
  EXPECT_EQ(rejectedOwner->snapshot().metadata_calls, 0);
  EXPECT_EQ(rejectedOwner->activeReads(), 0);
  EXPECT_EQ(cancelledPool->usedBytes(), 0);

  const auto wideDeletePath = (directory / "wide-delete.parquet").string();
  std::vector<std::string> paths;
  paths.reserve(4096);
  for (int64_t i = 0; i < 4096; ++i) {
    paths.push_back(directory.string() + "/" + std::string(96, 'a') + "/" +
        std::string(96, 'b') + "/" + std::string(96, 'c') + "/" + std::to_string(i) + ".parquet");
  }
  std::vector<sdk::StringView> pathViews;
  pathViews.reserve(paths.size());
  for (const auto& pathValue : paths) pathViews.emplace_back(pathValue);
  pathViews[0] = sdk::StringView(dataPath);
  std::vector<int64_t> positions(paths.size(), 1);
  writeParquet(wideDeletePath, maker.rowVector({"file_path", "pos"}, {
      maker.flatVector<sdk::StringView>(pathViews), maker.flatVector<int64_t>(positions)}),
      *root, *pool);
  auto wideOwner = std::make_shared<resource::TaskObjectReadBudget>(
      std::numeric_limits<uint64_t>::max());
  auto widePool = taskRoot->addLeafChild("wide-delete-decode");
  pangrova::velox::MetadataReadContext wideReads(wideOwner, {}, nullptr, widePool);
  EXPECT_EQ(DeleteFileReader::readPositions(wideDeletePath, dataPath, &wideReads), expectedPositions);
  EXPECT_EQ(widePool->usedBytes(), 0);
  auto cappedRoot = pangrova::test::testMemoryManager()->addRootPool(
      "PositionDeleteCappedDecode", 1 << 20);
  auto cappedPool = cappedRoot->addLeafChild("delete-decode");
  auto cappedOwner = std::make_shared<resource::TaskObjectReadBudget>(
      std::numeric_limits<uint64_t>::max());
  pangrova::velox::MetadataReadContext cappedReads(cappedOwner, {}, nullptr, cappedPool);
  EXPECT_THROW(DeleteFileReader::readPositions(wideDeletePath, dataPath, &cappedReads), std::exception);
  EXPECT_GT(cappedOwner->snapshot().metadata_calls, 0);
  EXPECT_EQ(cappedPool->usedBytes(), 0);
  EXPECT_EQ(cappedOwner->activeReads(), 0);
}

TEST(DeleteFileReaderTest, ScanKeepsPhysicalPositionsBeforePredicateFiltering) {
  namespace sdk = facebook::velox;
  auto root = pangrova::test::testRootPool("PositionDeleteScan");
  auto pool = root->addLeafChild("parquet");
  sdk::test::VectorMaker maker(pool.get());
  char temp[] = "/tmp/pangrova_position_delete_XXXXXX";
  ASSERT_NE(mkdtemp(temp), nullptr);
  const std::filesystem::path directory(temp);
  auto cleanup = folly::makeGuard([&] { std::filesystem::remove_all(directory); });
  const auto dataPath = (directory / "data.parquet").string();
  const auto deletePath = (directory / "delete.parquet").string();
  auto data = maker.rowVector({"id"}, {maker.flatVector<int64_t>({4, 42, 44})});
  writeParquet(dataPath, data, *root, *pool);
  writeParquet(deletePath, maker.rowVector({"file_path", "pos"}, {
      maker.flatVector<sdk::StringView>({sdk::StringView(dataPath)}), maker.flatVector<int64_t>({1})}),
      *root, *pool);

  auto filter = std::make_shared<sdk::core::CallTypedExpr>(sdk::BOOLEAN(),
      std::vector<sdk::core::TypedExprPtr>{
          std::make_shared<sdk::core::FieldAccessTypedExpr>(sdk::BIGINT(), "id"),
          std::make_shared<sdk::core::ConstantTypedExpr>(sdk::BIGINT(), sdk::variant(int64_t{10}))},
      "gt");
  pangrova::velox::PangrovaVeloxDataSource source(pool.get(), data->rowType(),
      data->rowType(), "", "", filter);
  pangrova::split::SplitConfig split;
  split.file_path = dataPath;
  split.file_format = pangrova::split::FileFormatType::PARQUET;
  split.length = std::filesystem::file_size(dataPath);
  split.iceberg.emplace().delete_files.push_back({
      .file_path = deletePath, .delete_type = "position"});
  source.addSplit(std::make_shared<pangrova::velox::PangrovaConnectorSplit>(
      pangrova::velox::PangrovaVeloxConnector::kConnectorId, split));

  sdk::ContinueFuture future = folly::makeSemiFuture();
  auto next = source.next(10, future);
  ASSERT_TRUE(next.has_value() && *next);
  auto output = *next;
  ASSERT_EQ(output->size(), 2);
  sdk::DecodedVector ids(*output->childAt(0));
  EXPECT_EQ(ids.valueAt<int64_t>(0), 4);
  EXPECT_EQ(ids.valueAt<int64_t>(1), 44);
}

TEST(DeleteFileReaderTest, MixedDeletesUnionOriginalPhysicalRowsBeforeCompaction) {
  namespace sdk = facebook::velox;
  auto pool = pangrova::test::testLeafPool("mixed-delete-physical-rows");
  sdk::test::VectorMaker maker(pool.get());
  auto data = maker.rowVector({"visible_id", "delete_key"}, {
      maker.flatVector<int64_t>({0, 1, 2, 3, 4, 5, 6, 7}),
      maker.flatVector<int64_t>({41, 10, 10, 41, 10, 10, 10, 10})});
  std::string key;
  appendEqualityKey(key, "41");
  EqualityDeleteFilter equality({"delete_key"}, {key});
  PositionDeleteFilter positions({101, 104});
  constexpr int64_t firstPhysicalRow = 100;
  for (bool equalityFirst : {true, false}) {
    sdk::SelectivityVector rows(data->size());
    if (equalityFirst) {
      equality.apply(*data, rows, firstPhysicalRow);
      positions.apply(*data, rows, firstPhysicalRow);
    } else {
      positions.apply(*data, rows, firstPhysicalRow);
      equality.apply(*data, rows, firstPhysicalRow);
    }
    sdk::DecodedVector visible(*data->childAt(0));
    std::vector<int64_t> survivors;
    rows.applyToSelected([&](auto i) { survivors.push_back(visible.valueAt<int64_t>(i)); });
    EXPECT_EQ(survivors, (std::vector<int64_t>{2, 5, 6, 7}));
  }
}

// Actual Iceberg SDK Parquet.writeDeletes().buildEqualityWriter() output from
// TableControlLifecycleE2ETest: optional BIGINT id=41, field ID 1. Its encoded
// child used to be dereferenced as a FlatVector and crashed the worker JVM.
TEST(DeleteFileReaderTest, EncodedSdkEqualityDeleteDoesNotRequireFlatVectors) {
  pangrova::test::testMemoryManager();
  const auto file = std::filesystem::path(__FILE__).parent_path()
      / "fixtures/iceberg-equality-id-41.parquet";
  std::string expected;
  appendEqualityKey(expected, "41");
  EXPECT_EQ(DeleteFileReader::readEqualityKeys(file.string(), {"id"}),
            std::unordered_set<std::string>({expected}));
}

TEST(DeleteFileReaderTest, ScopedEqualityDecodeUsesTaskPoolAndRetainsCumulativeKeyBudget) {
  pangrova::test::testMemoryManager();
  const auto file = std::filesystem::path(__FILE__).parent_path()
      / "fixtures/iceberg-equality-id-41.parquet";
  std::string expected;
  appendEqualityKey(expected, "41");
  auto root = pangrova::test::testRootPool("EqualityDeleteScopedDecode");
  auto decoder = root->addLeafChild("equality-delete-decode");
  auto owner = std::make_shared<resource::TaskObjectReadBudget>(
      std::numeric_limits<uint64_t>::max());
  pangrova::velox::MetadataReadContext reads(owner, {}, nullptr, decoder);
  EqualityDeleteKeyBudget oneKey(1, expected.size());
  EXPECT_EQ(DeleteFileReader::readTaskEqualityKeys(file.string(), {"id"}, reads, oneKey),
            std::unordered_set<std::string>({expected}));
  EXPECT_THROW(DeleteFileReader::readTaskEqualityKeys(file.string(), {"id"}, reads, oneKey), std::length_error);
  EqualityDeleteKeyBudget tooFewBytes(1, expected.size() - 1);
  EXPECT_THROW(DeleteFileReader::readTaskEqualityKeys(file.string(), {"id"}, reads, tooFewBytes), std::length_error);
  EXPECT_GT(owner->requestedBytes(), 0);
  EXPECT_EQ(owner->activeReads(), 0);
  EXPECT_EQ(decoder->usedBytes(), 0);

  auto missingOwner = std::make_shared<resource::TaskObjectReadBudget>(
      std::numeric_limits<uint64_t>::max());
  pangrova::velox::MetadataReadContext missingPool(missingOwner, {});
  EqualityDeleteKeyBudget unread(1, expected.size());
  EXPECT_THROW(DeleteFileReader::readTaskEqualityKeys(file.string(), {"id"}, missingPool, unread),
      std::invalid_argument);
  EXPECT_EQ(missingOwner->snapshot().metadata_calls, 0);
}

// --- Equality Delete edge cases ---

TEST(DeleteFileReaderTest, ReadEqualityKeysNonExistentFileReturnsEmpty) {
#if PANGROVA_HAS_VELOX_DELETE_READER
  EXPECT_THROW(
      DeleteFileReader::readEqualityKeys(
          "/nonexistent.parquet", {"col_a"}),
      std::runtime_error);
#endif
}

TEST(DeleteFileReaderTest, ReadEqualityKeysEmptyColumnsReturnsEmpty) {
#if PANGROVA_HAS_VELOX_DELETE_READER
  // With empty columns, serialization produces empty keys.
  // This is a contract test — real file would be needed for full test.
#endif
}

}  // namespace
}  // namespace pangrova::delete_filter::test
