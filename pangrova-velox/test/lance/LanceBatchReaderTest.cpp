// LanceBatchReaderTest: GoogleTest unit tests for LanceBatchReader.
//
// Tests cover:
//   - Construction validation (null pool, null type, empty path)
//   - Reading pre-created .lance files with correct row counts
//   - Column projection (only requested columns returned)
//   - Predicate execution is covered by LanceFilterExecutionTest (real Velox Task).
//   - VECTOR(dim) type mapping to FixedSizeList<Float32>
//   - Exhaustion semantics (hasNext/next after end-of-dataset)
//
// Requirements: 1.3, 1.6, 1.8, 1.9

#include <gtest/gtest.h>

#include <array>
#include <barrier>
#include <bit>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <unistd.h>

#include <arrow/c/abi.h>
#include <folly/ScopeGuard.h>
#include <openssl/evp.h>

#include "TestMemoryHelper.h"
#include "lance/LanceBatchReader.h"
#include "LanceTestDataset.h"
#include "LanceDatasetTestFixture.h"
#include "lance/LanceBatchWriter.h"
#include "engine/delete/PaimonSnapshotDeletionFilter.h"
#include "engine/velox/memory/VeloxMemoryGovernor.h"
#include "engine/velox/connector/PangrovaVeloxConnector.h"
#include "engine/velox/connector/PangrovaTableHandle.h"

#include "lance_c_ffi.h"
#include "pangrova/protocol/v2/result.pb.h"
#include "pangrova/protocol/v2/task.pb.h"

#include "velox/common/base/Exceptions.h"
#include "velox/functions/prestosql/types/UuidType.h"
#include "velox/type/Type.h"
#include "velox/type/Filter.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/arrow/Bridge.h"
#include "velox/vector/tests/utils/VectorMaker.h"

namespace pangrova::lance::test {
namespace {

using namespace facebook::velox;
using pangrova::test::PartitionedTestDatasetReader;

// ---------------------------------------------------------------------------
// Test fixture: creates temporary Lance datasets for reader tests.
// ---------------------------------------------------------------------------

class LanceBatchReaderTest : public LanceDatasetTestFixture {};

// ---------------------------------------------------------------------------
// Construction validation
// ---------------------------------------------------------------------------

TEST_F(LanceBatchReaderTest, RejectsNullMemoryPool) {
  auto outputType = ROW({"id"}, {BIGINT()});
  EXPECT_THROW(
      PartitionedTestDatasetReader(nullptr, outputType, "/tmp/not-opened.lance", 1, {}),
      std::invalid_argument);
}

TEST_F(LanceBatchReaderTest, RejectsNullOutputType) {
  EXPECT_THROW(
      PartitionedTestDatasetReader(pool_.get(), nullptr, "/tmp/not-opened.lance", 1, {}),
      std::invalid_argument);
}

TEST_F(LanceBatchReaderTest, RejectsEmptyFilePath) {
  auto outputType = ROW({"id"}, {BIGINT()});
  EXPECT_THROW(
      PartitionedTestDatasetReader(pool_.get(), outputType, "", 1, {}),
      std::invalid_argument);
}

TEST_F(LanceBatchReaderTest, RejectsNonexistentFile) {
  auto outputType = ROW({"id"}, {BIGINT()});
  EXPECT_THROW(
      PartitionedTestDatasetReader(
          pool_.get(), outputType, "/nonexistent/path/data.lance", 1, {}),
      std::runtime_error);
}

TEST_F(LanceBatchReaderTest, RejectsUnpinnedOrMissingVersion) {
  auto path = writeSimpleDataset(2);
  auto outputType = ROW({"id", "name"}, {BIGINT(), VARCHAR()});
  EXPECT_THROW(
      PartitionedTestDatasetReader(pool_.get(), outputType, path, 0, {}),
      std::invalid_argument);
  EXPECT_THROW(
      PartitionedTestDatasetReader(pool_.get(), outputType, path, 2, {}),
      std::runtime_error);
}

TEST_F(LanceBatchReaderTest, RequiredFfiAbiAndRuntimeAreReady) {
  EXPECT_EQ(
      lance_ffi_abi_version(),
      static_cast<uint32_t>(PANGROVA_LANCE_C_FFI_ABI_VERSION));
  EXPECT_EQ(lance_ffi_runtime_init(), 0);
}


// ---------------------------------------------------------------------------
// Basic read: correct row count and values
// ---------------------------------------------------------------------------

TEST_F(LanceBatchReaderTest, ReadsAllRowsFromSimpleDataset) {
  auto path = writeSimpleDataset(5);
  auto outputType = ROW({"id", "name"}, {BIGINT(), VARCHAR()});

  PartitionedTestDatasetReader reader(pool_.get(), outputType, path, datasetVersion(path), {});

  EXPECT_TRUE(reader.hasNext());

  int64_t totalRows = 0;
  while (reader.hasNext()) {
    auto batch = reader.next(1024);
    if (!batch) {
      break;
    }
    totalRows += batch->size();
  }

  EXPECT_EQ(totalRows, 5);
  EXPECT_FALSE(reader.hasNext());
}

TEST_F(LanceBatchReaderTest, ReadsCorrectValuesFromSimpleDataset) {
  auto path = writeSimpleDataset(3);
  auto outputType = ROW({"id", "name"}, {BIGINT(), VARCHAR()});

  PartitionedTestDatasetReader reader(pool_.get(), outputType, path, datasetVersion(path), {});

  auto batch = reader.next(1024);
  ASSERT_NE(batch, nullptr);
  ASSERT_EQ(batch->size(), 3);

  auto idCol = batch->childAt(0)->asFlatVector<int64_t>();
  EXPECT_EQ(idCol->valueAt(0), 1);
  EXPECT_EQ(idCol->valueAt(1), 2);
  EXPECT_EQ(idCol->valueAt(2), 3);

  auto nameCol = batch->childAt(1)->asFlatVector<StringView>();
  EXPECT_EQ(nameCol->valueAt(0).str(), "row_1");
  EXPECT_EQ(nameCol->valueAt(1).str(), "row_2");
  EXPECT_EQ(nameCol->valueAt(2).str(), "row_3");
}

// ---------------------------------------------------------------------------
// Column projection
// ---------------------------------------------------------------------------

TEST_F(LanceBatchReaderTest, ColumnProjectionReadsOnlyRequestedColumns) {
  auto path = writeFilterableDataset();
  auto outputType = ROW({"id", "score"}, {BIGINT(), DOUBLE()});

  PartitionedTestDatasetReader reader(
      pool_.get(), outputType, path, datasetVersion(path), {"id", "score"});

  auto batch = reader.next(1024);
  ASSERT_NE(batch, nullptr);
  EXPECT_EQ(batch->childrenSize(), 2);
  EXPECT_EQ(batch->size(), 10);

  auto idCol = batch->childAt(0)->asFlatVector<int64_t>();
  EXPECT_EQ(idCol->valueAt(0), 1);

  auto scoreCol = batch->childAt(1)->asFlatVector<double>();
  EXPECT_EQ(scoreCol->valueAt(0), 50.0);
}

TEST_F(LanceBatchReaderTest, RowCountCarrierDoesNotProjectDatasetPayload) {
  const auto path = (tmpDir_ / "row-carrier.lance").string();
  // The first column is a wide payload rather than a cheap fixed-width id.
  const auto storedType = ROW({"payload", "id"}, {VARCHAR(), BIGINT()});
  auto payloads = BaseVector::create(VARCHAR(), 5, pool_.get());
  auto ids = BaseVector::create(BIGINT(), 5, pool_.get());
  const std::string payload(128 * 1024, 'x');
  for (vector_size_t row = 0; row < 5; ++row) {
    payloads->asFlatVector<StringView>()->set(row, StringView(payload));
    ids->asFlatVector<int64_t>()->set(row, row + 1);
  }
  auto input = std::make_shared<RowVector>(pool_.get(), storedType, nullptr, 5,
      std::vector<VectorPtr>{payloads, ids});
  const auto config = createConfig(path, "row-carrier", storedType);
  LanceBatchWriter writer(pool_, storedType, config);
  writer.writeBatch(input);
  auto fragment = writer.finish();
  ASSERT_EQ(commitFragment(config, fragment), 1);
  const std::string position(pangrova::velox::kPhysicalRowPositionColumnName);
  // COUNT(*) and projection of only a not-yet-written logical column both
  // use SDK row-address metadata, not the first stored user column.
  const auto emptyType = ROW({}, {});
  const auto missingType = ROW({"added"}, {VARCHAR()});
  for (const auto& type : {emptyType, missingType}) {
    const std::vector<std::string> names = type->names();
    PartitionedTestDatasetReader reader(
        pool_.get(), type, path, datasetVersion(path), names);
    ASSERT_EQ(reader.outputType()->names(), std::vector<std::string>{position});
    ASSERT_TRUE(reader.outputType()->childAt(0)->equivalent(*BIGINT()));
    int64_t expected = 0;
    while (auto batch = reader.next(2)) {
      ASSERT_LE(batch->size(), 2);
      ASSERT_EQ(batch->childrenSize(), 1);
      auto offsets = batch->childAt(0)->asFlatVector<int64_t>();
      ASSERT_NE(offsets, nullptr);
      for (vector_size_t i = 0; i < batch->size(); ++i) {
        EXPECT_EQ(offsets->valueAt(i), expected++);
      }
    }
    EXPECT_EQ(expected, 5);
  }
}

TEST_F(LanceBatchReaderTest, ConnectorCountAndMissingColumnDropTheInternalRowCarrier) {
  const auto path = writeSimpleDataset(5);
  const auto storage = pangrova::test::testStorageBinding(path);
  const auto partition = pangrova::test::testScanPage(path, 1, storage).partitions(0);
  const auto emptyType = ROW({}, {});
  const auto missingType = ROW({"added"}, {VARCHAR()});
  for (const auto& type : {emptyType, missingType}) {
    pangrova::velox::PangrovaVeloxDataSource dataSource(pool_.get(), type, type);
    pangrova::split::SplitConfig split;
    split.split_id = "row-carrier";
    split.connector_id = "lance";
    split.file_path = path;
    split.file_format = pangrova::split::FileFormatType::LANCE;
    split.source_snapshot = "1";
    split.storage_binding = storage;
    split.lance_read_unit = pangrova::test::testReadDetail(partition);
    if (type->size() != 0) {
      split.column_mappings = {{.source_id = -1, .target_id = 1,
          .source_name = "added", .target_name = "added"}};
    }
    dataSource.addSplit(std::make_shared<pangrova::velox::PangrovaConnectorSplit>(
        "lance", std::move(split)));
    int64_t total = 0;
    for (;;) {
      auto future = ContinueFuture::makeEmpty();
      auto next = dataSource.next(2, future);
      ASSERT_TRUE(next.has_value());
      if (!next.value()) break;
      auto rows = next.value();
      ASSERT_TRUE(rows->type()->equivalent(*type));
      ASSERT_EQ(rows->childrenSize(), type->size());
      if (type->size() != 0) {
        for (vector_size_t i = 0; i < rows->size(); ++i) {
          EXPECT_TRUE(rows->childAt(0)->isNullAt(i));
        }
      }
      total += rows->size();
    }
    EXPECT_EQ(total, 5);
  }
}

TEST_F(LanceBatchReaderTest, MissingProjectedColumnsAreDeferredToEvolution) {
  auto path = writeSimpleDataset(2);
  auto requestedType = ROW({"id", "added"}, {BIGINT(), DOUBLE()});

  PartitionedTestDatasetReader reader(
      pool_.get(), requestedType, path, datasetVersion(path), {"id", "added"});
  ASSERT_EQ(reader.outputType()->size(), 1);
  EXPECT_EQ(reader.outputType()->nameOf(0), "id");

  auto batch = reader.next(1024);
  ASSERT_NE(batch, nullptr);
  EXPECT_EQ(batch->size(), 2);
  EXPECT_EQ(batch->childrenSize(), 1);
}

TEST_F(
    LanceBatchReaderTest,
    ConnectorAppliesPhysicalRenamePromotionDefaultAndPartition) {
  auto path = (tmpDir_ / "schema_evolution.lance").string();
  auto physicalType = ROW({"old_id", "unused"}, {INTEGER(), VARCHAR()});
  auto ids = BaseVector::create(INTEGER(), 2, pool_.get());
  ids->asFlatVector<int32_t>()->set(0, 17);
  ids->asFlatVector<int32_t>()->set(1, 29);
  auto unused = BaseVector::create(VARCHAR(), 2, pool_.get());
  unused->asFlatVector<StringView>()->set(0, StringView("a"));
  unused->asFlatVector<StringView>()->set(1, StringView("b"));
  auto input = std::make_shared<RowVector>(
      pool_.get(), physicalType, nullptr, 2,
      std::vector<VectorPtr>{ids, unused});
  auto writerConfig = createConfig(path, "schema-evolution", physicalType);
  LanceBatchWriter writer(pool_, physicalType, writerConfig);
  writer.writeBatch(input);
  auto fragment = writer.finish();
  EXPECT_EQ(commitFragment(writerConfig, fragment), 1);

  auto outputType = ROW(
      {"id", "added", "region"}, {BIGINT(), DOUBLE(), VARCHAR()});
  pangrova::velox::PangrovaVeloxDataSource dataSource(
      pool_.get(), outputType, outputType);
  pangrova::split::SplitConfig split;
  split.split_id = "lance-evolution";
  split.connector_id = "lance";
  split.file_path = path;
  split.file_format = pangrova::split::FileFormatType::LANCE;
  split.source_snapshot = "1";
  split.storage_binding = pangrova::test::testStorageBinding(path);
  split.lance_read_unit = pangrova::test::testReadDetail(
      pangrova::test::testScanPage(path, 1, split.storage_binding).partitions(0));
  split.partition_values["region"] = "us-east";
  split.column_mappings = {
      {.source_id = 1,
       .target_id = 10,
       .source_name = "old_id",
       .target_name = "id"},
      {.source_id = 2,
       .target_id = 20,
       .source_name = "not_yet_written",
       .target_name = "added",
       .default_value = "1.5"}};
  split.type_promotions = {
      {.field_id = 10,
       .source_type = "integer",
       .target_type = "bigint",
       .column_name = "id"}};
  dataSource.addSplit(
      std::make_shared<pangrova::velox::PangrovaConnectorSplit>(
          "lance", std::move(split)));

  auto future = ContinueFuture::makeEmpty();
  auto result = dataSource.next(1024, future);
  ASSERT_TRUE(result.has_value());
  ASSERT_NE(result.value(), nullptr);
  auto batch = result.value();
  ASSERT_TRUE(batch->type()->equivalent(*outputType));
  ASSERT_EQ(batch->size(), 2);
  EXPECT_EQ(batch->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 17);
  EXPECT_EQ(batch->childAt(0)->asFlatVector<int64_t>()->valueAt(1), 29);
  EXPECT_DOUBLE_EQ(
      batch->childAt(1)->as<SimpleVector<double>>()->valueAt(0), 1.5);
  EXPECT_EQ(
      batch->childAt(2)->as<SimpleVector<StringView>>()
          ->valueAt(0)
          .str(),
      "us-east");
}

TEST_F(LanceBatchReaderTest, ConnectorRejectsUnpinnedSnapshot) {
  auto path = writeSimpleDataset(1);
  auto outputType = ROW({"id", "name"}, {BIGINT(), VARCHAR()});
  pangrova::velox::PangrovaVeloxDataSource dataSource(
      pool_.get(), outputType, outputType);
  pangrova::split::SplitConfig split;
  split.split_id = "lance-unpinned";
  split.connector_id = "lance";
  split.file_path = path;
  split.file_format = pangrova::split::FileFormatType::LANCE;
  split.source_snapshot = "latest";
  EXPECT_THROW(
      dataSource.addSplit(
          std::make_shared<pangrova::velox::PangrovaConnectorSplit>(
              "lance", std::move(split))),
      std::invalid_argument);
}

TEST_F(LanceBatchReaderTest, ProjectionPreservesPunctuationAndRejectsDuplicates) {
  auto path = (tmpDir_ / "punctuation.lance").string();
  auto storedType = ROW({"id", "payload,raw"}, {BIGINT(), VARCHAR()});
  auto ids = BaseVector::create(BIGINT(), 1, pool_.get());
  ids->asFlatVector<int64_t>()->set(0, 42);
  auto payloads = BaseVector::create(VARCHAR(), 1, pool_.get());
  payloads->asFlatVector<StringView>()->set(0, StringView("kept"));
  auto batch = std::make_shared<RowVector>(
      pool_.get(), storedType, nullptr, 1,
      std::vector<VectorPtr>{ids, payloads});
  auto config = createConfig(path, "punctuation", storedType);
  LanceBatchWriter writer(pool_, storedType, config);
  writer.writeBatch(batch);
  auto fragment = writer.finish();
  EXPECT_EQ(commitFragment(config, fragment), 1);

  auto projectedType = ROW({"payload,raw"}, {VARCHAR()});
  PartitionedTestDatasetReader reader(
      pool_.get(), projectedType, path, datasetVersion(path), {"payload,raw"});
  auto projected = reader.next(1024);
  ASSERT_NE(projected, nullptr);
  ASSERT_EQ(projected->childrenSize(), 1);
  EXPECT_EQ(
      projected->childAt(0)->asFlatVector<StringView>()->valueAt(0).str(),
      "kept");

  EXPECT_THROW(
      PartitionedTestDatasetReader(
          pool_.get(), ROW({"id", "id"}, {BIGINT(), BIGINT()}), path,
          datasetVersion(path),
          {"id", "id"}),
      std::runtime_error);
}


// ---------------------------------------------------------------------------
// VECTOR payload
// ---------------------------------------------------------------------------

TEST_F(LanceBatchReaderTest, ReadsVectorPayloadWithStableDimension) {
  auto path = writeVectorDataset();
  auto vecType = ARRAY(REAL());
  auto outputType = ROW({"id", "embedding"}, {BIGINT(), vecType});

  PartitionedTestDatasetReader reader(pool_.get(), outputType, path, datasetVersion(path), {});

  auto batch = reader.next(1024);
  ASSERT_NE(batch, nullptr);
  ASSERT_EQ(batch->size(), 3);

  auto idCol = batch->childAt(0)->asFlatVector<int64_t>();
  EXPECT_EQ(idCol->valueAt(0), 1);
  EXPECT_EQ(idCol->valueAt(1), 2);
  EXPECT_EQ(idCol->valueAt(2), 3);

  auto embCol = batch->childAt(1)->as<ArrayVector>();
  ASSERT_NE(embCol, nullptr);
  EXPECT_EQ(embCol->sizeAt(0), 4);
  EXPECT_EQ(embCol->sizeAt(1), 4);
  EXPECT_EQ(embCol->sizeAt(2), 4);

  // First row embedding: [0.0, 0.1, 0.2, 0.3]
  auto elements = embCol->elements()->asFlatVector<float>();
  EXPECT_FLOAT_EQ(elements->valueAt(0), 0.0f);
  EXPECT_FLOAT_EQ(elements->valueAt(1), 0.1f);
  EXPECT_FLOAT_EQ(elements->valueAt(2), 0.2f);
  EXPECT_FLOAT_EQ(elements->valueAt(3), 0.3f);
}

TEST_F(LanceBatchReaderTest, ExactSdkTemporalProjectionKeepsNestedMicroseconds) {
  using facebook::velox::test::VectorMaker;
  const auto path = (tmpDir_ / "precise-media-clock.lance").string();
  VectorMaker maker(pool_.get());
  auto ids = maker.flatVector<int64_t>({1, 2, 3, 4, 5});
  auto millis = maker.flatVectorNullable<int64_t>(
      {0, 1, 45'296'123, 86'399'999, std::nullopt}, TIME());
  auto micros = maker.flatVectorNullable<int64_t>(
      {1, 1001, 45'296'123'456, 86'399'999'999, std::nullopt}, TIME_MICRO_UTC());
  const std::vector<vector_size_t> offsets{0, 1, 2, 3, 4};
  auto clock = maker.rowVector({"ms", "us", "samples"},
      {millis, micros, maker.arrayVector(offsets, micros)});
  auto input = maker.rowVector({"id", "clock"}, {ids, clock});
  const auto storedType = std::dynamic_pointer_cast<const RowType>(input->type());
  const auto config = createConfig(path, "precise-media-clock", storedType);
  LanceBatchWriter writer(pool_, storedType, config);
  writer.writeBatch(input);
  const auto fragment = writer.finish();
  ASSERT_EQ(commitFragment(config, fragment), 1);

  // The independently reopened exact SDK snapshot retains the declared scalar
  // and nested list temporal types, including sub-millisecond values and NULL.
  auto expected = maker.rowVector({"clock", "id"}, {clock, ids});
  const auto projection = std::dynamic_pointer_cast<const RowType>(expected->type());
  PartitionedTestDatasetReader reader(pool_.get(), projection, path, 1, {"clock", "id"});
  vector_size_t seen = 0;
  while (auto batch = reader.next(2)) {
    ASSERT_GT(batch->size(), 0);
    ASSERT_LE(batch->size(), 2);
    ASSERT_EQ(*batch->type(), *projection);
    for (vector_size_t row = 0; row < batch->size(); ++row) {
      ASSERT_LT(seen, expected->size());
      EXPECT_TRUE(expected->equalValueAt(batch.get(), seen, row)) << "row " << seen;
      ++seen;
    }
  }
  EXPECT_EQ(seen, expected->size());
}

TEST_F(LanceBatchReaderTest, ExactSdkProjectionKeepsNestedUuidAndDecimalIdentity) {
  using facebook::velox::test::VectorMaker;
  const auto path = (tmpDir_ / "precise-media-identities.lance").string();
  VectorMaker maker(pool_.get());
  const auto asUuid = [](uint64_t high, uint64_t low) {
    return std::bit_cast<int128_t>((static_cast<__uint128_t>(high) << 64) | low);
  };
  const auto first = asUuid(0x0123456789abcdefULL, 0x0123456789abcdefULL);
  const auto last = asUuid(0xfedcba9876543210ULL, 0xfedcba9876543210ULL);
  auto rowIds = maker.flatVector<int64_t>({1, 2, 3});
  auto frameIds = maker.flatVectorNullable<int128_t>({first, std::nullopt, last}, UUID());
  const auto unscaled = static_cast<int128_t>(1234567890123456789LL) * 1'000'000'000 + 123456789;
  auto scales = maker.flatVectorNullable<int128_t>(
      {unscaled, std::nullopt, -1}, DECIMAL(38, 9));
  const std::vector<vector_size_t> offsets{0, 1, 2};
  auto identity = maker.rowVector({"frame_id", "scale", "targets"},
      {frameIds, scales, maker.arrayVector(offsets, frameIds)});
  auto input = maker.rowVector({"id", "identity"}, {rowIds, identity});
  const auto storedType = std::dynamic_pointer_cast<const RowType>(input->type());
  const auto config = createConfig(path, "precise-media-identities", storedType);
  LanceBatchWriter writer(pool_, storedType, config);
  writer.writeBatch(input);
  const auto fragment = writer.finish();
  ASSERT_EQ(commitFragment(config, fragment), 1);

  // Retain both the canonical identity type and the exact decimal scale,
  // including a UUID with its high bit set, normal NULL and a nested UUID list.
  auto expected = maker.rowVector({"identity", "id"}, {identity, rowIds});
  const auto projection = std::dynamic_pointer_cast<const RowType>(expected->type());
  PartitionedTestDatasetReader reader(pool_.get(), projection, path, 1, {"identity", "id"});
  vector_size_t seen = 0;
  while (auto batch = reader.next(1)) {
    ASSERT_EQ(batch->size(), 1);
    ASSERT_EQ(*batch->type(), *projection);
    ASSERT_LT(seen, expected->size());
    EXPECT_TRUE(expected->equalValueAt(batch.get(), seen, 0)) << "row " << seen;
    ++seen;
  }
  EXPECT_EQ(seen, expected->size());
}

// ---------------------------------------------------------------------------
// Exhaustion semantics
// ---------------------------------------------------------------------------

TEST_F(LanceBatchReaderTest, NextReturnsNullAfterExhaustion) {
  auto path = writeSimpleDataset(2);
  auto outputType = ROW({"id", "name"}, {BIGINT(), VARCHAR()});

  PartitionedTestDatasetReader reader(pool_.get(), outputType, path, datasetVersion(path), {});

  while (reader.hasNext()) {
    auto batch = reader.next(1024);
    if (!batch) {
      break;
    }
  }

  EXPECT_FALSE(reader.hasNext());
  EXPECT_EQ(reader.next(1024), nullptr);
}

TEST_F(LanceBatchReaderTest, BatchSizeLimitsRowsPerCall) {
  auto path = writeSimpleDataset(10);
  auto outputType = ROW({"id", "name"}, {BIGINT(), VARCHAR()});

  PartitionedTestDatasetReader reader(pool_.get(), outputType, path, datasetVersion(path), {});

  auto batch = reader.next(3);
  ASSERT_NE(batch, nullptr);
  EXPECT_LE(batch->size(), 3);
}

TEST_F(LanceBatchReaderTest, ChangingBatchLimitPreservesRowsAndBackpressure) {
  auto path = writeSimpleDataset(10);
  auto outputType = ROW({"id", "name"}, {BIGINT(), VARCHAR()});
  PartitionedTestDatasetReader reader(pool_.get(), outputType, path, datasetVersion(path), {});

  int64_t expectedId = 1;
  for (uint64_t limit : {7ULL, 1ULL, 2ULL}) {
    auto batch = reader.next(limit);
    ASSERT_NE(batch, nullptr);
    ASSERT_EQ(batch->size(), limit);
    auto ids = batch->childAt(0)->asFlatVector<int64_t>();
    for (facebook::velox::vector_size_t row = 0; row < batch->size(); ++row) {
      EXPECT_EQ(ids->valueAt(row), expectedId++);
    }
  }
  EXPECT_EQ(expectedId, 11);
  EXPECT_EQ(reader.next(1), nullptr);
  EXPECT_FALSE(reader.hasNext());
}


TEST_F(LanceBatchReaderTest, DatasetPhysicalPositionsReachConnectorWithExactSourceIdentity) {
  const auto path = writeSimpleDataset(5);
  const std::string source(pangrova::velox::kSourceObjectIdColumnName);
  const std::string position(pangrova::velox::kPhysicalRowPositionColumnName);
  const std::vector<RowTypePtr> types{
      ROW({"id", source, position}, {BIGINT(), VARCHAR(), BIGINT()}),
      ROW({position, "id", source}, {BIGINT(), BIGINT(), VARCHAR()}),
      ROW({source, "region", position, "id"}, {VARCHAR(), VARCHAR(), BIGINT(), BIGINT()})};
  for (const auto& type : types) {
    SCOPED_TRACE(type->toString());
    pangrova::velox::PangrovaVeloxDataSource dataSource(pool_.get(), type, type);
    pangrova::split::SplitConfig split;
    split.split_id = "dataset-partition";
    split.connector_id = "lance";
    split.file_path = path;
    split.file_format = pangrova::split::FileFormatType::LANCE;
    split.source_snapshot = "1";
    split.storage_binding = pangrova::test::testStorageBinding(path);
    const auto partition = pangrova::test::testScanPage(path, 1, split.storage_binding).partitions(0);
    split.lance_read_unit = pangrova::test::testReadDetail(partition);
    split.data_object_id = "table-a:1:" + std::to_string(partition.partition_id());
    const auto expectedSource = split.data_object_id;
    if (type->containsChild("region")) split.partition_values.emplace("region", "test-region");
    dataSource.addSplit(std::make_shared<pangrova::velox::PangrovaConnectorSplit>("lance", std::move(split)));
    dataSource.addDynamicFilter(type->getChildIdx("id"), std::make_shared<common::BigintRange>(2, 4, false));
    auto future = ContinueFuture::makeEmpty();
    const auto result = dataSource.next(1024, future);
    ASSERT_TRUE(result.has_value());
    ASSERT_NE(result.value(), nullptr);
    const auto rows = result.value();
    ASSERT_EQ(rows->size(), 3);
    ASSERT_EQ(rows->childrenSize(), type->size());
    ASSERT_TRUE(rows->type()->equivalent(*type));
    for (vector_size_t row = 0; row < rows->size(); ++row) {
      EXPECT_EQ(rows->childAt(type->getChildIdx("id"))->as<SimpleVector<int64_t>>()->valueAt(row), row + 2);
      EXPECT_EQ(rows->childAt(type->getChildIdx(source))->as<SimpleVector<StringView>>()->valueAt(row).str(), expectedSource);
      EXPECT_EQ(rows->childAt(type->getChildIdx(position))->as<SimpleVector<int64_t>>()->valueAt(row), row + 1);
      if (type->containsChild("region")) {
        EXPECT_EQ(rows->childAt(type->getChildIdx("region"))->as<SimpleVector<StringView>>()->valueAt(row).str(), "test-region");
      }
    }
  }
}

TEST_F(LanceBatchReaderTest, DatasetPhysicalPositionsRejectManifestBoundsAndTypeDrift) {
  const auto path = writeSimpleDataset(5);
  const auto storage = pangrova::test::testStorageBinding(path);
  auto partition = pangrova::test::testScanPage(path, 1, storage).partitions(0);
  const std::string position(pangrova::velox::kPhysicalRowPositionColumnName);
  const auto type = ROW({"id", position}, {BIGINT(), BIGINT()});
  auto drift = partition;
  drift.mutable_manifest_sha256()->set_digest(std::string(32, 'x'));
  EXPECT_THROW((LanceBatchReader(pool_.get(), type, path, 1, {"id", position}, storage,
      pangrova::test::testReadDetail(drift), 0)), std::runtime_error);
  drift = partition;
  drift.set_physical_rows(partition.physical_rows() + 1);
  EXPECT_THROW((LanceBatchReader(pool_.get(), type, path, 1, {"id", position}, storage,
      pangrova::test::testReadDetail(drift), 0)), std::runtime_error);
  const auto scalar = ROW({"id", position}, {BIGINT(), VARCHAR()});
  EXPECT_THROW((LanceBatchReader(pool_.get(), scalar, path, 1, {"id", position}, storage,
      pangrova::test::testReadDetail(partition), 0)), std::invalid_argument);
}

TEST_F(LanceBatchReaderTest, RejectsUnboundedBatchRequest) {
  auto path = writeSimpleDataset(2);
  auto outputType = ROW({"id", "name"}, {BIGINT(), VARCHAR()});
  PartitionedTestDatasetReader reader(pool_.get(), outputType, path, datasetVersion(path), {});
  EXPECT_THROW(
      reader.next(PANGROVA_LANCE_C_FFI_MAX_BATCH_ROWS + 1ULL),
      std::runtime_error);

  auto first = reader.next(1);
  ASSERT_NE(first, nullptr);
  EXPECT_EQ(first->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 1);
  EXPECT_THROW(
      reader.next(PANGROVA_LANCE_C_FFI_MAX_BATCH_ROWS + 1ULL),
      std::runtime_error);
  auto second = reader.next(1);
  ASSERT_NE(second, nullptr);
  EXPECT_EQ(second->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 2);
}

TEST_F(LanceBatchReaderTest, ActualImportTaskCapFailureClosesCursorWithoutSkippingRows) {
  const auto path = writeVectorDataset();
  const auto version = datasetVersion(path);
  const auto storage = pangrova::test::testStorageBinding(path);
  const auto partition = pangrova::test::testScanPage(path, version, storage).partitions(0);
  const auto detail = pangrova::test::testReadDetail(partition);
  const auto type = ROW({"id", "embedding"}, {BIGINT(), ARRAY(REAL())});

  // The accepted SDK partition is real. Reserve the entire task cap so the
  // first batch's Velox list-size allocation fails only after Rust exported
  // and advanced the cursor. Releasing the pressure must not resume at row 2.
  constexpr int64_t kTaskBytes = 1024 * 1024;
  auto* governor = pangrova::jni::globalVeloxMemoryGovernor();
  ASSERT_NE(governor, nullptr);
  const auto activeBefore = governor->getMemorySnapshot().active_pool_count;
  {
    auto task = governor->createTaskPool("lance-reader-import-cap", "task-0", kTaskBytes);
    auto leaf = task->addLeafChild("reader");
    ASSERT_EQ(leaf->maxCapacity(), kTaskBytes);
    LanceBatchReader reader(leaf.get(), type, path, version, {"id", "embedding"},
        storage, detail, 0);
    ASSERT_TRUE(reader.hasNext());
    std::string firstFailure;
    {
      void* pressure = leaf->allocate(kTaskBytes);
      auto release = folly::makeGuard([&] { leaf->free(pressure, kTaskBytes); });
      ASSERT_EQ(leaf->usedBytes(), kTaskBytes);
      try {
        (void)reader.next(1);
      } catch (const VeloxRuntimeError& error) {
        EXPECT_EQ(error.errorCode(), error_code::kMemCapExceeded);
        firstFailure = error.what();
      } catch (const std::runtime_error& error) {
        // The Arrow normalization layer may be the first allocator to
        // reject the layout. ColumnarMemoryPool translates that to Status.
        firstFailure = error.what();
        EXPECT_NE(firstFailure.find("Out of memory"), std::string::npos);
      }
      ASSERT_FALSE(firstFailure.empty());
      EXPECT_EQ(leaf->usedBytes(), kTaskBytes);
    }
    ASSERT_EQ(leaf->usedBytes(), 0);
    const auto requireSameFailure = [&](const auto& action) {
      try {
        action();
        ADD_FAILURE() << "An already-consumed batch cannot be skipped or treated as EOF";
      } catch (const std::exception& error) {
        EXPECT_EQ(error.what(), firstFailure);
      }
    };
    requireSameFailure([&] { (void)reader.hasNext(); });
    requireSameFailure([&] { (void)reader.next(1); });
    requireSameFailure([&] { (void)reader.lastBatchRowStart(); });

    // Reopen the same admitted read unit with available memory; the beginning
    // remains intact and every row is readable, including the failed row.
    LanceBatchReader reopened(leaf.get(), type, path, version, {"id", "embedding"},
        storage, detail, 0);
    int64_t id = 1;
    while (auto batch = reopened.next(1)) {
      ASSERT_EQ(batch->size(), 1);
      EXPECT_EQ(batch->childAt(0)->asFlatVector<int64_t>()->valueAt(0), id++);
    }
    EXPECT_EQ(id, 4);
    EXPECT_FALSE(reopened.hasNext());
    EXPECT_EQ(leaf->usedBytes(), 0);
  }
  EXPECT_EQ(governor->getMemorySnapshot().active_pool_count, activeBefore);
}

TEST_F(LanceBatchReaderTest, SdkDeletionContainerUsesOrdinarySharedRangeCrcAndCardinality) {
  roaring::Roaring bitmap;
  bitmap.add(1);
  bitmap.add(3);
  std::string portable(bitmap.getSizeInBytes(), '\0');
  bitmap.write(portable.data());
  const auto integer = [](uint32_t value) {
    std::string bytes(4, '\0');
    for (size_t index = 0; index < 4; ++index) bytes[index] = static_cast<char>(value >> ((3 - index) * 8));
    return bytes;
  };
  std::string body = integer(1581511376u) + portable;
  boost::crc_32_type crc;
  crc.process_bytes(body.data(), body.size());
  const std::string payload = integer(body.size()) + body + integer(crc.checksum());
  const auto file = (tmpDir_ / "shared-deletion-index.bin").string();
  {
    std::ofstream output(file, std::ios::binary);
    output << std::string(13, 'p') << payload << std::string(9, 's');
  }
  protocol::v2::DeletionVectorReference reference;
  reference.set_opaque_location(file);
  reference.set_byte_offset(13);
  reference.set_byte_length(body.size());
  reference.set_cardinality(2);
  reference.set_physical_rows(5);
  const auto storage = pangrova::test::testStorageBinding(file);
  const uint64_t deadline = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count() + 60000;
  auto budget = std::make_shared<resource::TaskObjectReadBudget>(8 + payload.size(), "tenant-a");
  resource::OrdinaryObjectRangeReader::Task task{storage, deadline, budget, pool_, {}};
  const auto before = pool_->usedBytes();
  delete_filter::PaimonSnapshotDeletionFilter filter(reference, task);
  EXPECT_EQ(pool_->usedBytes(), before);
  EXPECT_EQ(budget->snapshot().metadata_calls, 1);
  EXPECT_EQ(budget->snapshot().payload_calls, 2);
  EXPECT_EQ(budget->requestedBytes(), 8 + payload.size());
  EXPECT_EQ(budget->completedReturnedBytes(), 8 + payload.size());
  EXPECT_EQ(budget->activeReads(), 0);
  auto row = std::make_shared<RowVector>(pool_.get(), ROW({"id"}, {BIGINT()}), nullptr, 5,
      std::vector<VectorPtr>{BaseVector::create(BIGINT(), 5, pool_.get())});
  SelectivityVector selected(5);
  filter.apply(*row, selected, 0);
  EXPECT_EQ(selected.countSelected(), 3);
  EXPECT_FALSE(selected.isValid(1));
  EXPECT_FALSE(selected.isValid(3));
  reference.mutable_exact_revision();
  EXPECT_THROW(delete_filter::PaimonSnapshotDeletionFilter(reference, task), std::invalid_argument);
  EXPECT_EQ(budget->snapshot().metadata_calls, 1);
  reference.clear_exact_revision();
  const auto withRow = pool_->usedBytes();
  task.budget = std::make_shared<resource::TaskObjectReadBudget>(7 + payload.size());
  EXPECT_THROW(delete_filter::PaimonSnapshotDeletionFilter(reference, task), resource::ObjectReadRejected);
  EXPECT_EQ(task.budget->completedReturnedBytes(), 8);
  EXPECT_EQ(task.budget->activeReads(), 0);
  EXPECT_EQ(pool_->usedBytes(), withRow);
  task.budget = std::make_shared<resource::TaskObjectReadBudget>(1024);
  task.deadline_epoch_ms = 1;
  EXPECT_THROW(delete_filter::PaimonSnapshotDeletionFilter(reference, task), std::runtime_error);
  EXPECT_EQ(task.budget->snapshot().metadata_calls, 0);
  task.deadline_epoch_ms = deadline;
  task.budget = std::make_shared<resource::TaskObjectReadBudget>(1024);
  folly::CancellationSource cancel;
  task.cancellation = cancel.getToken();
  cancel.requestCancellation();
  EXPECT_THROW(delete_filter::PaimonSnapshotDeletionFilter(reference, task), resource::ObjectReadRejected);
  EXPECT_EQ(task.budget->snapshot().metadata_calls, 0);
  task.cancellation = folly::CancellationToken{};
  reference.set_cardinality(3);
  EXPECT_THROW(delete_filter::PaimonSnapshotDeletionFilter(reference, task), std::invalid_argument);
  reference.set_cardinality(2);
  reference.set_physical_rows(3);
  EXPECT_THROW(delete_filter::PaimonSnapshotDeletionFilter(reference, task), std::invalid_argument);
  reference.set_physical_rows(5);
  {
    std::fstream output(file, std::ios::binary | std::ios::in | std::ios::out);
    output.seekp(13 + payload.size() - 1);
    output.put(static_cast<char>(payload.back() ^ 1));
  }
  EXPECT_THROW(delete_filter::PaimonSnapshotDeletionFilter(reference, task), std::invalid_argument);
}

TEST_F(LanceBatchReaderTest, OrdinaryReaderJoinsBoundedWindowsInOneTaskBuffer) {
  constexpr uint64_t size = 8 * 1024 * 1024 + 7;
  const auto file = (tmpDir_ / "ordinary-vector.bin").string();
  {
    std::ofstream output(file, std::ios::binary);
    output.put('a');
    output.seekp(size - 1);
    output.put('z');
    ASSERT_TRUE(output.good());
  }
  const auto storage = pangrova::test::testStorageBinding(file);
  const uint64_t deadline = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count() + 60000;
  auto budget = std::make_shared<resource::TaskObjectReadBudget>(size);
  auto taskRoot = pangrova::test::testRootPool("ordinary-range-task");
  auto taskPool = taskRoot->addLeafChild("deletion-vector");
  const auto before = taskPool->usedBytes();
  bool consumed = false;
  {
    resource::OrdinaryObjectRangeReader reader({storage, deadline, budget, taskPool, {}}, file);
    reader.read(0, size, [&](std::string_view bytes) {
      ASSERT_EQ(bytes.size(), size);
      EXPECT_EQ(bytes.front(), 'a');
      EXPECT_EQ(bytes.back(), 'z');
      EXPECT_GE(taskPool->usedBytes(), before + size);
      consumed = true;
    });
  }
  EXPECT_TRUE(consumed);
  EXPECT_EQ(taskPool->usedBytes(), before);
  EXPECT_EQ(budget->snapshot().metadata_calls, 1);
  EXPECT_EQ(budget->snapshot().payload_calls, 2);
  EXPECT_EQ(budget->completedReturnedBytes(), size);
  EXPECT_EQ(budget->activeReads(), 0);
}

}  // namespace
}  // namespace pangrova::lance::test
