#include "capabilities/artifact/OrderedTabularChunkWriter.h"
#include "capabilities/artifact/VerifiedTabularRangeReader.h"
#include "TestTempDirectory.h"

#include <arrow/array.h>
#include <arrow/builder.h>
#include <arrow/io/file.h>
#include <arrow/ipc/reader.h>
#include <arrow/memory_pool.h>
#include <gtest/gtest.h>
#include <openssl/evp.h>

#include <array>
#include <fstream>
#include <iterator>

namespace pangrova::artifact {
namespace {
auto sourceSchema() {
  return arrow::schema({arrow::field("id", arrow::int64()), arrow::field("label", arrow::utf8())});
}

std::shared_ptr<arrow::RecordBatch> batch(
    const std::shared_ptr<arrow::Schema>& schema, int first, int count, int width = 100) {
  arrow::Int64Builder ids;
  arrow::StringBuilder labels;
  for (int i = first; i < first + count; ++i) {
    EXPECT_TRUE(ids.Append(i).ok());
    if (i % 7 == 0) EXPECT_TRUE(labels.AppendNull().ok());
    else EXPECT_TRUE(labels.Append(std::string(width + i % 19, 'a' + i % 26)).ok());
  }
  return arrow::RecordBatch::Make(schema, count,
      {ids.Finish().ValueOrDie(), labels.Finish().ValueOrDie()});
}

std::string digest(const std::string& path) {
  std::ifstream file(path, std::ios::binary);
  std::string data((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
  std::array<unsigned char, EVP_MAX_MD_SIZE> hash{};
  unsigned int size = 0;
  EXPECT_EQ(EVP_Digest(data.data(), data.size(), hash.data(), &size, EVP_sha256(), nullptr), 1);
  EXPECT_EQ(size, 32);
  return {reinterpret_cast<char*>(hash.data()), size};
}

TEST(OrderedTabularChunkWriterTest, SplitsOversizedBatchesIntoExactIndependentOrderedStreams) {
  pangrova::test::TestTempDirectory directory;
  auto schema = sourceSchema();
  constexpr uint64_t limit = 2048;
  constexpr uint64_t total = 1 << 20;
  OrderedTabularChunkWriter writer(directory.path(), schema, arrow::default_memory_pool(),
      limit, total, 64, [] { return false; });
  writer.append(batch(schema, 0, 43));
  writer.append(batch(schema, 43, 77));
  const auto& chunks = writer.finish();
  ASSERT_GT(chunks.size(), 2);
  uint64_t bytes = 0, rows = 0;
  std::vector<TabularRangeFile> files;
  for (size_t i = 0; i < chunks.size(); ++i) {
    const auto& chunk = chunks[i];
    EXPECT_EQ(chunk.ordinal, i);
    EXPECT_GT(chunk.row_count, 0);
    EXPECT_LE(chunk.size_bytes, limit);
    EXPECT_EQ(std::filesystem::file_size(chunk.path), chunk.size_bytes);
    bytes += chunk.size_bytes;
    rows += chunk.row_count;
    auto file = arrow::io::ReadableFile::Open(chunk.path).ValueOrDie();
    auto reader = arrow::ipc::RecordBatchStreamReader::Open(file).ValueOrDie();
    EXPECT_TRUE(reader->schema()->Equals(*schema, true));
    uint64_t independent_rows = 0;
    while (auto next = reader->Next().ValueOrDie()) {
      independent_rows += next->num_rows();
    }
    EXPECT_EQ(independent_rows, chunk.row_count);
    files.push_back({chunk.path, chunk.size_bytes, digest(chunk.path),
        chunk.row_count, 0, chunk.row_count});
  }
  EXPECT_EQ(rows, 120);
  EXPECT_LE(bytes, total);

  auto verified = VerifiedTabularRangeReader::open(std::move(files), schema,
      {"label", "id"}, 120, total, limit, arrow::default_memory_pool(), [] { return false; });
  ASSERT_TRUE(verified.ok()) << verified.status();
  int expected = 0;
  while (auto next = (*verified)->next(5).ValueOrDie()) {
    auto ids = std::static_pointer_cast<arrow::Int64Array>(next->column(1));
    auto labels = std::static_pointer_cast<arrow::StringArray>(next->column(0));
    for (int64_t row = 0; row < next->num_rows(); ++row) {
      EXPECT_EQ(ids->Value(row), expected);
      EXPECT_EQ(labels->IsNull(row), expected % 7 == 0);
      ++expected;
    }
  }
  EXPECT_EQ(expected, 120);
}

TEST(OrderedTabularChunkWriterTest, PacksOrdinaryVariableWidthBatchesIntoExistingCohortGrant) {
  auto schema = sourceSchema();
  constexpr uint64_t limit = 16 * 1024;
  struct Case {
    int rows_per_batch;
    int batches;
    int width;
    uint32_t objects;
  };
  // One oversized producer batch and multiple individually fitting batches
  // both use remaining exact capacity. Neither changes the admitted limits.
  for (const auto& fixture : {Case{100, 1, 1000, 6}, Case{15, 8, 700, 5}}) {
    pangrova::test::TestTempDirectory directory;
    const auto total = limit * fixture.objects;
    OrderedTabularChunkWriter writer(directory.path(), schema, arrow::default_memory_pool(),
        limit, total, fixture.objects, [] { return false; });
    for (int b = 0; b < fixture.batches; ++b) {
      writer.append(batch(schema, b * fixture.rows_per_batch, fixture.rows_per_batch, fixture.width));
    }
    const auto& chunks = writer.finish();
    ASSERT_EQ(chunks.size(), fixture.objects);
    uint64_t bytes = 0;
    std::vector<TabularRangeFile> files;
    for (const auto& chunk : chunks) {
      EXPECT_EQ(chunk.ordinal, files.size());
      EXPECT_EQ(std::filesystem::file_size(chunk.path), chunk.size_bytes);
      EXPECT_LE(chunk.size_bytes, limit);
      bytes += chunk.size_bytes;
      files.push_back({chunk.path, chunk.size_bytes, digest(chunk.path),
          chunk.row_count, 0, chunk.row_count});
    }
    EXPECT_LE(bytes, total);
    const auto rows = fixture.rows_per_batch * fixture.batches;
    auto verified = VerifiedTabularRangeReader::open(std::move(files), schema, {"label", "id"},
        rows, total, limit, arrow::default_memory_pool(), [] { return false; });
    ASSERT_TRUE(verified.ok()) << verified.status();
    int expected = 0;
    while (auto next = (*verified)->next(5).ValueOrDie()) {
      auto ids = std::static_pointer_cast<arrow::Int64Array>(next->column(1));
      auto labels = std::static_pointer_cast<arrow::StringArray>(next->column(0));
      for (int64_t row = 0; row < next->num_rows(); ++row, ++expected) {
        EXPECT_EQ(ids->Value(row), expected);
        EXPECT_EQ(labels->IsNull(row), expected % 7 == 0);
        if (expected % 7 != 0) {
          EXPECT_EQ(labels->GetString(row), std::string(fixture.width + expected % 19, 'a' + expected % 26));
        }
      }
    }
    EXPECT_EQ(expected, rows);
  }
}

TEST(OrderedTabularChunkWriterTest, GenuineEmptyInputProducesExactlyOneSchemaBearingObject) {
  pangrova::test::TestTempDirectory directory;
  auto schema = sourceSchema();
  OrderedTabularChunkWriter writer(directory.path(), schema, arrow::default_memory_pool(),
      2048, 2048, 1, [] { return false; });
  const auto& chunks = writer.finish();
  ASSERT_EQ(chunks.size(), 1);
  EXPECT_EQ(chunks.front().row_count, 0);
  EXPECT_EQ(chunks.front().ordinal, 0);
  auto file = arrow::io::ReadableFile::Open(chunks.front().path).ValueOrDie();
  auto reader = arrow::ipc::RecordBatchStreamReader::Open(file).ValueOrDie();
  EXPECT_TRUE(reader->schema()->Equals(*schema, true));
  EXPECT_FALSE(reader->Next().ValueOrDie());
}

TEST(OrderedTabularChunkWriterTest, RequiredColumnViolationPoisonsEntireCohort) {
  pangrova::test::TestTempDirectory directory;
  auto schema = sourceSchema();
  OrderedTabularChunkWriter writer(directory.path(), schema, arrow::default_memory_pool(),
      2048, 1 << 20, 64, {}, {1});
  writer.append(batch(schema, 1, 6));
  EXPECT_THROW(writer.append(batch(schema, 7, 1)), std::invalid_argument);
  EXPECT_THROW(writer.finish(), std::runtime_error);
  EXPECT_THROW(OrderedTabularChunkWriter(directory.path(), schema, arrow::default_memory_pool(),
      2048, 1 << 20, 64, {}, {2}), std::invalid_argument);
}

TEST(OrderedTabularChunkWriterTest, SingleOversizedRowCannotProduceATruncatedCohort) {
  pangrova::test::TestTempDirectory directory;
  auto schema = sourceSchema();
  OrderedTabularChunkWriter writer(directory.path(), schema, arrow::default_memory_pool(),
      2048, 8192, 4, [] { return false; });
  EXPECT_THROW(writer.append(batch(schema, 1, 1, 4096)), std::runtime_error);
  EXPECT_THROW(writer.finish(), std::runtime_error);
}

TEST(OrderedTabularChunkWriterTest, CountTotalBudgetAndCancellationCannotPublishPartialCohort) {
  auto schema = sourceSchema();
  auto rows = batch(schema, 1, 100);
  for (auto object_count : {1u, 64u}) {
    pangrova::test::TestTempDirectory directory;
    const uint64_t total = object_count == 1 ? 1 << 20 : 3000;
    {
      OrderedTabularChunkWriter writer(directory.path(), schema, arrow::default_memory_pool(),
          2048, total, object_count, [] { return false; });
      EXPECT_THROW(writer.append(rows), std::runtime_error);
      EXPECT_THROW(writer.finish(), std::runtime_error);
    }
    uint64_t bytes = 0;
    for (const auto& entry : std::filesystem::directory_iterator(directory.path())) {
      EXPECT_LE(entry.file_size(), 2048);
      bytes += entry.file_size();
    }
    EXPECT_LE(bytes, total);
  }
  pangrova::test::TestTempDirectory directory;
  bool cancelled = false;
  OrderedTabularChunkWriter writer(directory.path(), schema, arrow::default_memory_pool(),
      2048, 1 << 20, 64, [&] { return cancelled; });
  writer.append(batch(schema, 1, 20));
  cancelled = true;
  EXPECT_THROW(writer.finish(), std::runtime_error);
}

}  // namespace
}  // namespace pangrova::artifact
