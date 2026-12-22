#include <gtest/gtest.h>

#include <arrow/array.h>
#include <arrow/builder.h>
#include <arrow/io/file.h>
#include <arrow/memory_pool.h>
#include <arrow/ipc/writer.h>
#include <openssl/evp.h>

#include <array>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>
#include <vector>

#include "TestTempDirectory.h"
#include "engine/resource/VerifiedTabularRangeReader.h"

namespace pangrova::resource::test {
namespace {

std::shared_ptr<arrow::Schema> sourceSchema() {
  return arrow::schema({arrow::field("id", arrow::int64()),
      arrow::field("label", arrow::utf8()), arrow::field("secret", arrow::int64())});
}

std::string fileSha(const std::filesystem::path& path) {
  std::ifstream input(path, std::ios::binary);
  const std::string data((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
  std::array<unsigned char, EVP_MAX_MD_SIZE> hash{};
  unsigned int size = 0;
  EXPECT_EQ(EVP_Digest(data.data(), data.size(), hash.data(), &size, EVP_sha256(), nullptr), 1);
  EXPECT_EQ(size, 32u);
  return {reinterpret_cast<const char*>(hash.data()), size};
}

TabularRangeFile writeObject(const std::filesystem::path& path, int start, int stop,
    uint64_t first, uint64_t last, std::shared_ptr<arrow::Schema> schema = sourceSchema()) {
  auto sink = arrow::io::FileOutputStream::Open(path.string()).ValueOrDie();
  auto writer = arrow::ipc::MakeStreamWriter(sink, schema).ValueOrDie();
  for (int from = start; from < stop; from += 2) {
    arrow::Int64Builder ids, secrets;
    arrow::StringBuilder labels;
    for (int i = from; i < std::min(from + 2, stop); ++i) {
      EXPECT_TRUE(ids.Append(i).ok());
      EXPECT_TRUE(secrets.Append(i + 100).ok());
      if (i == 3) EXPECT_TRUE(labels.AppendNull().ok());
      else EXPECT_TRUE(labels.Append("row-" + std::to_string(i)).ok());
    }
    auto values = std::vector<std::shared_ptr<arrow::Array>>{
        ids.Finish().ValueOrDie(), labels.Finish().ValueOrDie(), secrets.Finish().ValueOrDie()};
    EXPECT_TRUE(writer->WriteRecordBatch(*arrow::RecordBatch::Make(schema,
        std::min(2, stop - from), std::move(values))).ok());
  }
  EXPECT_TRUE(writer->Close().ok());
  EXPECT_TRUE(sink->Close().ok());
  return {path.string(), std::filesystem::file_size(path), fileSha(path),
      static_cast<uint64_t>(stop - start), first, last};
}

constexpr uint64_t kBound = 1024 * 1024;
} // namespace

TEST(VerifiedTabularRangeReaderTest, ReadsExactRangeAcrossObjectsWithProjectionAndNulls) {
  pangrova::test::TestTempDirectory directory;
  auto first = writeObject(directory.path() / "a.arrow", 0, 5, 2, 5);
  auto second = writeObject(directory.path() / "b.arrow", 5, 9, 0, 3);
  auto result = VerifiedTabularRangeReader::open({first, second}, sourceSchema(), {"label", "id"},
      6, kBound, kBound, arrow::default_memory_pool(), [] { return false; });
  ASSERT_TRUE(result.ok()) << result.status();
  auto reader = std::move(*result);
  EXPECT_EQ(reader->schema()->field_names(), (std::vector<std::string>{"label", "id"}));
  std::vector<int64_t> values;
  bool null_seen = false;
  for (;;) {
    auto next = reader->next(1);
    ASSERT_TRUE(next.ok()) << next.status();
    if (!*next) break;
    ASSERT_EQ((*next)->num_rows(), 1);
    EXPECT_EQ((*next)->num_columns(), 2);
    auto ids = std::static_pointer_cast<arrow::Int64Array>((*next)->column(1));
    auto labels = std::static_pointer_cast<arrow::StringArray>((*next)->column(0));
    values.push_back(ids->Value(0));
    if (ids->Value(0) == 3) null_seen = labels->IsNull(0);
    else EXPECT_EQ(labels->GetString(0), "row-" + std::to_string(ids->Value(0)));
  }
  EXPECT_EQ(values, (std::vector<int64_t>{2, 3, 4, 5, 6, 7}));
  EXPECT_TRUE(null_seen);
}

TEST(VerifiedTabularRangeReaderTest, ReadsLateProjectedRangeWithoutReplayingVerifiedPrefixBatches) {
  pangrova::test::TestTempDirectory directory;
  auto first = writeObject(directory.path() / "a.arrow", 0, 512, 501, 512);
  auto second = writeObject(directory.path() / "b.arrow", 512, 530, 0, 8);
  arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
  auto result = VerifiedTabularRangeReader::open({first, second}, sourceSchema(), {"label", "id"},
      19, kBound, kBound, &pool, [] { return false; }, {0, 2});
  ASSERT_TRUE(result.ok()) << result.status();
  auto reader = std::move(*result);
  auto before = pool.num_allocations();
  int64_t expected = 501;
  while (auto next = reader->next(3).ValueOrDie()) {
    auto ids = std::static_pointer_cast<arrow::Int64Array>(next->column(1));
    auto labels = std::static_pointer_cast<arrow::StringArray>(next->column(0));
    for (int64_t row = 0; row < next->num_rows(); ++row, ++expected) {
      EXPECT_EQ(ids->Value(row), expected);
      EXPECT_EQ(labels->GetString(row), "row-" + std::to_string(expected));
    }
  }
  EXPECT_EQ(expected, 520);
  // The full receipt and required-field preflight ran before collecting this
  // count. The requested range no longer re-decodes 250 unrelated batches.
  EXPECT_LT(pool.num_allocations() - before, 200);
  reader.reset();
  EXPECT_EQ(pool.bytes_allocated(), 0);
}

TEST(VerifiedTabularRangeReaderTest, RetainsSequentialDictionaryStateForLateRanges) {
  pangrova::test::TestTempDirectory directory;
  auto dictionaryType = arrow::dictionary(arrow::int32(), arrow::utf8());
  auto schema = arrow::schema({arrow::field("id", arrow::int64()), arrow::field("label", dictionaryType)});
  arrow::StringBuilder dictionaryBuilder;
  for (const auto* value : {"north", "east", "south", "west"}) {
    ASSERT_TRUE(dictionaryBuilder.Append(value).ok());
  }
  auto dictionary = dictionaryBuilder.Finish().ValueOrDie();
  auto path = directory.path() / "dictionary.arrow";
  auto sink = arrow::io::FileOutputStream::Open(path.string()).ValueOrDie();
  auto writer = arrow::ipc::MakeStreamWriter(sink, schema).ValueOrDie();
  for (int64_t start = 0; start < 12; start += 2) {
    arrow::Int64Builder ids;
    arrow::Int32Builder indices;
    for (int64_t row = start; row < start + 2; ++row) {
      ASSERT_TRUE(ids.Append(row).ok());
      ASSERT_TRUE(indices.Append(static_cast<int32_t>(row % 4)).ok());
    }
    auto labels = arrow::DictionaryArray::FromArrays(dictionaryType,
        indices.Finish().ValueOrDie(), dictionary).ValueOrDie();
    auto batch = arrow::RecordBatch::Make(schema, 2, {ids.Finish().ValueOrDie(), labels});
    ASSERT_TRUE(writer->WriteRecordBatch(*batch).ok());
  }
  ASSERT_TRUE(writer->Close().ok());
  ASSERT_TRUE(sink->Close().ok());
  TabularRangeFile file{path.string(), std::filesystem::file_size(path), fileSha(path), 12, 7, 11};
  arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
  auto result = VerifiedTabularRangeReader::open({file}, schema, {"label", "id"},
      4, kBound, kBound, &pool, [] { return false; }, {0});
  ASSERT_TRUE(result.ok()) << result.status();
  auto reader = std::move(*result);
  const std::vector<std::string> values{"north", "east", "south", "west"};
  int64_t expected = 7;
  while (auto next = reader->next(3).ValueOrDie()) {
    auto ids = std::static_pointer_cast<arrow::Int64Array>(next->column(1));
    auto labels = std::static_pointer_cast<arrow::DictionaryArray>(next->column(0));
    auto dictionaryValues = std::static_pointer_cast<arrow::StringArray>(labels->dictionary());
    for (int64_t row = 0; row < next->num_rows(); ++row, ++expected) {
      EXPECT_EQ(ids->Value(row), expected);
      EXPECT_EQ(dictionaryValues->GetString(labels->GetValueIndex(row)), values.at(expected % 4));
    }
  }
  EXPECT_EQ(expected, 11);
  reader.reset();
  EXPECT_EQ(pool.bytes_allocated(), 0);
}

TEST(VerifiedTabularRangeReaderTest, LargeExactCohortUsesBoundedFileHandlesAndReopensReceipts) {
  pangrova::test::TestTempDirectory directory;
  constexpr int object_count = 512;
  std::vector<TabularRangeFile> objects;
  uint64_t bytes = 0;
  for (int object = 0; object < object_count; ++object) {
    auto path = directory.path() / (std::to_string(object) + ".arrow");
    objects.push_back(writeObject(path, 2 * object, 2 * object + 2, 0, 2));
    bytes += objects.back().size_bytes;
  }
  // Count only this test's local artifact handles. The reader itself never
  // enumerates filesystem entries; all artifact paths came from exact receipts.
  const auto canonical_directory = std::filesystem::canonical(directory.path());
  const auto open_handles = [&] {
    size_t count = 0;
    for (const auto& entry : std::filesystem::directory_iterator("/proc/self/fd")) {
      std::error_code error;
      auto target = std::filesystem::read_symlink(entry.path(), error);
      if (!error && target.parent_path() == canonical_directory) ++count;
    }
    return count;
  };
  auto result = VerifiedTabularRangeReader::open(objects, sourceSchema(), {"label", "id"},
      object_count * 2, bytes, kBound, arrow::default_memory_pool(), {}, {0, 2});
  ASSERT_TRUE(result.ok()) << result.status();
  auto reader = std::move(*result);
  if (std::filesystem::exists("/proc/self/fd")) EXPECT_EQ(open_handles(), 32);
  int expected = 0;
  while (auto next = reader->next(1).ValueOrDie()) {
    auto ids = std::static_pointer_cast<arrow::Int64Array>(next->column(1));
    auto labels = std::static_pointer_cast<arrow::StringArray>(next->column(0));
    ASSERT_EQ(next->num_rows(), 1);
    EXPECT_EQ(ids->Value(0), expected);
    if (expected == 3) EXPECT_TRUE(labels->IsNull(0));
    else EXPECT_EQ(labels->GetString(0), "row-" + std::to_string(expected));
    ++expected;
  }
  EXPECT_EQ(expected, object_count * 2);
  if (std::filesystem::exists("/proc/self/fd")) EXPECT_EQ(open_handles(), 0);
}

TEST(VerifiedTabularRangeReaderTest, VerifiesEveryObjectBeforeExposingFirstBatch) {
  pangrova::test::TestTempDirectory directory;
  auto first = writeObject(directory.path() / "a.arrow", 0, 2, 0, 2);
  auto second = writeObject(directory.path() / "b.arrow", 2, 4, 0, 2);
  second.sha256.assign(32, 'x');
  auto result = VerifiedTabularRangeReader::open({first, second}, sourceSchema(), {"id"},
      4, kBound, kBound, arrow::default_memory_pool(), {});
  ASSERT_FALSE(result.ok());
  EXPECT_NE(result.status().ToString().find("SHA-256 mismatch"), std::string::npos);
}

TEST(VerifiedTabularRangeReaderTest, VerifiesRequiredUnprojectedFieldsBeforeAnyRows) {
  pangrova::test::TestTempDirectory directory;
  auto first = writeObject(directory.path() / "a.arrow", 0, 2, 0, 2);
  auto second = writeObject(directory.path() / "b.arrow", 2, 4, 0, 2);
  auto invalid = VerifiedTabularRangeReader::open({first, second}, sourceSchema(), {"id"},
      4, kBound, kBound, arrow::default_memory_pool(), {}, {1});
  ASSERT_FALSE(invalid.ok());
  EXPECT_NE(invalid.status().ToString().find("null in a required source field"), std::string::npos);
  auto valid = VerifiedTabularRangeReader::open({first, second}, sourceSchema(), {"id"},
      4, kBound, kBound, arrow::default_memory_pool(), {}, {0, 2});
  ASSERT_TRUE(valid.ok()) << valid.status();
  EXPECT_EQ((*valid)->schema()->field_names(), (std::vector<std::string>{"id"}));
  auto next = (*valid)->next(2);
  ASSERT_TRUE(next.ok()) << next.status();
  ASSERT_TRUE(*next);
  EXPECT_EQ((*next)->num_columns(), 1);
  EXPECT_FALSE(VerifiedTabularRangeReader::open({first}, sourceSchema(), {"id"},
      2, kBound, kBound, arrow::default_memory_pool(), {}, {3}).ok());
}

TEST(VerifiedTabularRangeReaderTest, RejectsReceiptRowCountSchemaExtentAndBudgetDrift) {
  pangrova::test::TestTempDirectory directory;
  auto object = writeObject(directory.path() / "a.arrow", 0, 4, 0, 3);
  auto open = [&](const TabularRangeFile& file, std::shared_ptr<arrow::Schema> schema,
      uint64_t bytes, uint64_t batch_bytes) {
    return VerifiedTabularRangeReader::open({file}, std::move(schema), {"id"},
        3, bytes, batch_bytes, arrow::default_memory_pool(), {});
  };
  auto changed = object;
  changed.row_count = 5;
  EXPECT_FALSE(open(changed, sourceSchema(), kBound, kBound).ok());
  EXPECT_FALSE(open(object, arrow::schema({arrow::field("id", arrow::int64())}), kBound, kBound).ok());
  EXPECT_FALSE(open(object, sourceSchema(), object.size_bytes - 1, kBound).ok());
  EXPECT_FALSE(open(object, sourceSchema(), kBound, 1).ok());
  // A checksum of a malformed stream is not enough: trailing bytes after the
  // IPC EOS are not part of a canonical Native export.
  std::ofstream tail(object.local_path, std::ios::binary | std::ios::app);
  tail << "trailing";
  tail.close();
  object.size_bytes = std::filesystem::file_size(object.local_path);
  object.sha256 = fileSha(object.local_path);
  EXPECT_FALSE(open(object, sourceSchema(), kBound, kBound).ok());
}

TEST(VerifiedTabularRangeReaderTest, EmptyRangeKeepsVerifiedSchemaAndCancellationStopsDelivery) {
  pangrova::test::TestTempDirectory directory;
  auto empty = writeObject(directory.path() / "empty.arrow", 0, 0, 0, 0);
  auto result = VerifiedTabularRangeReader::open({empty}, sourceSchema(), {"label"},
      0, kBound, kBound, arrow::default_memory_pool(), {});
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ((*result)->schema()->field_names(), (std::vector<std::string>{"label"}));
  auto eof = (*result)->next(2);
  ASSERT_TRUE(eof.ok()) << eof.status();
  EXPECT_FALSE(*eof);

  bool cancelled = false;
  auto object = writeObject(directory.path() / "full.arrow", 0, 4, 0, 4);
  result = VerifiedTabularRangeReader::open({object}, sourceSchema(), {"id"},
      4, kBound, kBound, arrow::default_memory_pool(), [&] { return cancelled; });
  ASSERT_TRUE(result.ok()) << result.status();
  ASSERT_TRUE((*result)->next(2).ok());
  cancelled = true;
  EXPECT_TRUE((*result)->next(2).status().IsCancelled());
}

} // namespace pangrova::resource::test
