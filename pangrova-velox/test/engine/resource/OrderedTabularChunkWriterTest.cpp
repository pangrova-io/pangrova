#include "engine/columnar/ArrowCData.h"
#include "engine/columnar/ColumnarImportLayout.h"
#include "engine/resource/OrderedTabularChunkWriter.h"
#include "engine/resource/VerifiedTabularRangeReader.h"
#include "TestTempDirectory.h"

#include <arrow/array.h>
#include <arrow/builder.h>
#include <arrow/c/bridge.h>
#include <arrow/io/file.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/reader.h>
#include <arrow/memory_pool.h>
#include <arrow/util/key_value_metadata.h>
#include <gtest/gtest.h>
#include <openssl/evp.h>

#include <array>
#include <fstream>
#include <iterator>
#include <utility>

namespace pangrova::resource {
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

TEST(OrderedTabularChunkWriterTest, FullChunksMatchIndependentArrowWriterByteForByte) {
  pangrova::test::TestTempDirectory directory;
  constexpr int64_t per_chunk = 256;
  constexpr int64_t count = 16384;
  const auto schema = arrow::schema({arrow::field("text", arrow::utf8())});
  arrow::StringBuilder values;
  for (int64_t row = 0; row < count; ++row) {
    ASSERT_TRUE(values.Append(std::string(32, static_cast<char>('a' + row % 26))).ok());
  }
  const auto input = arrow::RecordBatch::Make(schema, count, {values.Finish().ValueOrDie()});
  auto independent = [&](int64_t start) {
    auto sink = arrow::io::BufferOutputStream::Create().ValueOrDie();
    auto writer = arrow::ipc::MakeStreamWriter(sink, schema).ValueOrDie();
    EXPECT_TRUE(writer->WriteRecordBatch(*input->Slice(start, per_chunk)).ok());
    EXPECT_TRUE(writer->Close().ok());
    return sink->Finish().ValueOrDie();
  };
  const auto bound = static_cast<uint64_t>(independent(0)->size());
  arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
  OrderedTabularChunkWriter writer(directory.path(), schema, &pool,
      bound + 8, (bound + 8) * (count / per_chunk), count / per_chunk, [] { return false; });
  writer.append(input);
  const auto& chunks = writer.finish();
  ASSERT_EQ(chunks.size(), count / per_chunk);
  for (size_t i = 0; i < chunks.size(); ++i) {
    EXPECT_EQ(chunks[i].ordinal, i);
    ASSERT_EQ(chunks[i].row_count, per_chunk);
    ASSERT_EQ(chunks[i].size_bytes, bound);
    auto file = arrow::io::ReadableFile::Open(chunks[i].path).ValueOrDie();
    auto bytes = file->Read(static_cast<int64_t>(bound)).ValueOrDie();
    EXPECT_TRUE(bytes->Equals(*independent(static_cast<int64_t>(i) * per_chunk)));
  }
  RecordProperty("arrow_pool_allocations", std::to_string(pool.num_allocations()));
}

TEST(OrderedTabularChunkWriterTest, PacksSkewedMediaAtExactIpcBoundariesAcrossOneLargeInput) {
  pangrova::test::TestTempDirectory directory;
  const auto schema = arrow::schema({arrow::field("media", arrow::binary())});
  constexpr int64_t count = 96;
  constexpr int64_t limit = 8192;
  arrow::BinaryBuilder media;
  for (int64_t row = 0; row < count; ++row) {
    const bool large = (row / 12) % 2 == 0;
    if (row % 11 == 0) ASSERT_TRUE(media.AppendNull().ok());
    else ASSERT_TRUE(media.Append(std::string(large ? 4100 : 29, static_cast<char>(row))).ok());
  }
  auto input = arrow::RecordBatch::Make(schema, count, {media.Finish().ValueOrDie()});
  OrderedTabularChunkWriter writer(directory.path(), schema, arrow::default_memory_pool(),
      limit, limit * count, count, [] { return false; });
  writer.append(input);
  int64_t position = 0;
  // Independent counting sink: encode with the ordinary Arrow stream writer,
  // trying every next row, without using the product's prefix-size algorithm.
  for (const auto& chunk : writer.finish()) {
    int64_t expected = 0, bytes = 0;
    for (int64_t length = 1; position + length <= count; ++length) {
      arrow::io::MockOutputStream sink;
      auto stream = arrow::ipc::MakeStreamWriter(&sink, schema).ValueOrDie();
      ASSERT_TRUE(stream->WriteRecordBatch(*input->Slice(position, length)).ok());
      ASSERT_TRUE(stream->Close().ok());
      const auto size = sink.GetExtentBytesWritten();
      if (size > limit) break;
      expected = length;
      bytes = size;
    }
    ASSERT_GT(expected, 0);
    EXPECT_EQ(chunk.row_count, static_cast<uint64_t>(expected));
    EXPECT_EQ(chunk.size_bytes, static_cast<uint64_t>(bytes));
    auto file = arrow::io::ReadableFile::Open(chunk.path).ValueOrDie();
    auto reader = arrow::ipc::RecordBatchStreamReader::Open(file).ValueOrDie();
    auto data = reader->Next().ValueOrDie();
    ASSERT_NE(data, nullptr);
    EXPECT_TRUE(data->Equals(*input->Slice(position, expected)));
    EXPECT_EQ(reader->Next().ValueOrDie(), nullptr);
    position += expected;
  }
  EXPECT_EQ(position, count);
}

void expectZeroArrowOffsets(const ArrowArray& array) {
  EXPECT_EQ(array.offset, 0);
  for (int64_t child = 0; child < array.n_children; ++child) {
    expectZeroArrowOffsets(*array.children[child]);
  }
  if (array.dictionary) expectZeroArrowOffsets(*array.dictionary);
}

TEST(OrderedTabularChunkWriterTest, ReopensNestedMultimodalRangeThroughNativeArrowBoundary) {
  pangrova::test::TestTempDirectory directory;
  auto schema = arrow::schema({arrow::field("id", arrow::int64(), false),
      arrow::field("media", arrow::binary(), true,
          arrow::key_value_metadata({"content"}, {"synthetic"})),
      arrow::field("frames", arrow::list(arrow::float32())), arrow::field("label", arrow::utf8())},
      arrow::key_value_metadata({"dataset-purpose"}, {"multimodal-qualification"}));
  arrow::Int64Builder ids;
  arrow::BinaryBuilder media;
  auto elements = std::make_shared<arrow::FloatBuilder>();
  arrow::ListBuilder frames(arrow::default_memory_pool(), elements);
  arrow::StringBuilder labels;
  constexpr int64_t rows = 72;
  for (int64_t i = 0; i < rows; ++i) {
    ASSERT_TRUE(ids.Append(i).ok());
    if (i % 9 == 0) ASSERT_TRUE(media.AppendNull().ok());
    else ASSERT_TRUE(media.Append(std::string(700 + i % 40, static_cast<char>(i))).ok());
    if (i % 11 == 0) {
      ASSERT_TRUE(frames.AppendNull().ok());
    } else {
      ASSERT_TRUE(frames.Append().ok());
      if (i % 7 != 0) {
        ASSERT_TRUE(elements->Append(static_cast<float>(i)).ok());
        ASSERT_TRUE(elements->AppendNull().ok());
        ASSERT_TRUE(elements->Append(static_cast<float>(i) / 2).ok());
      }
    }
    if (i % 5 == 0) ASSERT_TRUE(labels.AppendNull().ok());
    else ASSERT_TRUE(labels.Append("frame-" + std::to_string(i)).ok());
  }
  auto source = arrow::RecordBatch::Make(schema, rows, {ids.Finish().ValueOrDie(),
      media.Finish().ValueOrDie(), frames.Finish().ValueOrDie(), labels.Finish().ValueOrDie()});
  ASSERT_TRUE(source->ValidateFull().ok());
  auto writePool = std::make_shared<arrow::ProxyMemoryPool>(arrow::default_memory_pool());
  constexpr uint64_t limit = 8192;
  constexpr uint64_t total = 16 * limit;
  std::vector<TabularRangeFile> files;
  uint64_t stored = 0;
  {
    OrderedTabularChunkWriter writer(directory.path(), schema, writePool.get(),
        limit, total, 16, [] { return false; }, {0});
    for (int64_t from = 0; from < rows; from += 24) writer.append(source->Slice(from, 24));
    const auto& chunks = writer.finish();
    ASSERT_GT(chunks.size(), 4);
    uint64_t count = 0;
    for (const auto& chunk : chunks) {
      EXPECT_EQ(chunk.ordinal, files.size());
      EXPECT_GT(chunk.row_count, 0);
      EXPECT_LE(chunk.size_bytes, limit);
      EXPECT_EQ(std::filesystem::file_size(chunk.path), chunk.size_bytes);
      files.push_back({chunk.path, chunk.size_bytes, digest(chunk.path),
          chunk.row_count, 0, chunk.row_count});
      stored += chunk.size_bytes;
      count += chunk.row_count;
    }
    EXPECT_EQ(count, rows);
    EXPECT_LE(stored, total);
  }
  EXPECT_EQ(writePool->bytes_allocated(), 0);
  ASSERT_GT(files.front().row_count, 2);
  ASSERT_GT(files.back().row_count, 1);
  files.front().start_row = 2;
  --files.back().stop_row;
  auto readPool = std::make_shared<arrow::ProxyMemoryPool>(arrow::default_memory_pool());
  auto layoutPool = std::make_shared<arrow::ProxyMemoryPool>(arrow::default_memory_pool());
  auto verified = VerifiedTabularRangeReader::open(std::move(files), schema, {"frames", "media", "id"},
      rows - 3, stored, limit, readPool.get(), [] { return false; }, {0});
  ASSERT_TRUE(verified.ok()) << verified.status();
  auto expected = arrow::schema({schema->field(2), schema->field(1), schema->field(0)}, schema->metadata());
  EXPECT_TRUE((*verified)->schema()->Equals(*expected, true));
  int64_t position = 2;
  while (auto next = (*verified)->next(3).ValueOrDie()) {
    EXPECT_LE(next->num_rows(), 3);
    columnar::ColumnarImportUsage usage;
    auto normalized = columnar::normalizeImportLayout(*next, layoutPool, usage).ValueOrDie();
    EXPECT_TRUE(normalized->Equals(*next));
    EXPECT_TRUE(normalized->schema()->Equals(*expected, true));
    columnar::ArrowCData data;
    ASSERT_TRUE(arrow::ExportRecordBatch(*normalized, &data.array, &data.schema).ok());
    expectZeroArrowOffsets(data.array);
    auto reopened = arrow::ImportRecordBatch(&data.array, &data.schema).ValueOrDie();
    EXPECT_TRUE(reopened->Equals(*next));
    EXPECT_TRUE(reopened->schema()->Equals(*expected, true));
    for (const auto& [output, input] : {std::pair{0, 2}, std::pair{1, 1}, std::pair{2, 0}}) {
      EXPECT_TRUE(reopened->column(output)->Equals(*source->column(input)->Slice(position, next->num_rows())));
    }
    position += next->num_rows();
  }
  EXPECT_EQ(position, rows - 1);
  verified->reset();
  EXPECT_EQ(readPool->bytes_allocated(), 0);
  EXPECT_EQ(layoutPool->bytes_allocated(), 0);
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
}  // namespace pangrova::resource
