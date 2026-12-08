// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#include "lance/LanceBlobInputReader.h"
#include "TestTempDirectory.h"

#include <arrow/api.h>
#include <arrow/c/bridge.h>
#include <arrow/c/abi.h>
#include <arrow/io/file.h>
#include <arrow/ipc/writer.h>
#include <openssl/evp.h>

#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <array>

namespace {
using pangrova::artifact::TabularRangeFile;
using pangrova::lance::LanceBlobInputReader;

void require(bool condition, const char* message) {
  if (!condition) throw std::runtime_error(message);
}

template <class T> T checked(arrow::Result<T> result) {
  if (!result.ok()) throw std::runtime_error(result.status().ToString());
  return std::move(result).ValueOrDie();
}
void checked(arrow::Status status) {
  if (!status.ok()) throw std::runtime_error(status.ToString());
}

std::shared_ptr<arrow::Schema> logicalSchema() {
  auto field = arrow::field("payload", arrow::struct_({
      arrow::field("data", arrow::large_binary()), arrow::field("uri", arrow::utf8())}), true,
      arrow::key_value_metadata({"ARROW:extension:name", "lance-encoding:blob-inline-size-threshold"},
          {"lance.blob.v2", "16"}));
  return arrow::schema({arrow::field("id", arrow::int64(), false), field},
      arrow::key_value_metadata({"lance.blob.managed"}, {"true"}));
}

TabularRangeFile writeInput(const std::filesystem::path& name,
    const std::shared_ptr<arrow::Schema>& schema, int64_t first, int64_t count) {
  arrow::Int64Builder ids;
  arrow::LargeBinaryBuilder payloads;
  for (auto id = first; id < first + count; ++id) {
    checked(ids.Append(id));
    checked(payloads.Append("media-" + std::to_string(id)));
  }
  auto uri = checked(arrow::MakeArrayOfNull(arrow::utf8(), count));
  auto data = checked(arrow::StructArray::Make({checked(payloads.Finish()), uri},
      schema->field(1)->type()->fields()));
  auto batch = arrow::RecordBatch::Make(schema, count, {checked(ids.Finish()), data});
  auto sink = checked(arrow::io::FileOutputStream::Open(name.string()));
  auto writer = checked(arrow::ipc::MakeStreamWriter(sink, schema));
  checked(writer->WriteRecordBatch(*batch));
  checked(writer->Close());
  checked(sink->Close());
  std::ifstream file(name, std::ios::binary);
  std::string bytes((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int size = 0;
  require(EVP_Digest(bytes.data(), bytes.size(), digest.data(), &size, EVP_sha256(), nullptr) == 1 &&
      size == 32, "fixture SHA-256");
  return {name.string(), bytes.size(), {reinterpret_cast<const char*>(digest.data()), size},
      static_cast<uint64_t>(count), 0, static_cast<uint64_t>(count)};
}

void run() {
  auto schema = logicalSchema();
  pangrova::test::TestTempDirectory directory;
  auto first = writeInput(directory.path() / "first.arrow", schema, 0, 71);
  auto second = writeInput(directory.path() / "second.arrow", schema, 71, 61);
  uint64_t bytes = first.size_bytes + second.size_bytes;
  auto pool = std::shared_ptr<arrow::MemoryPool>(arrow::default_memory_pool(), [](auto*) {});
  auto input = checked(LanceBlobInputReader::open({first, second}, schema, 132, bytes, pool,
      [] { return false; }));
  require(input->schema()->Equals(*schema, true), "preserve table and logical extension metadata");

  // The same Arrow C Stream handoff consumed by the official SDK writer.
  ArrowArrayStream exported{};
  checked(arrow::ExportRecordBatchReader(std::move(input), &exported));
  auto reconstructed = checked(arrow::ImportRecordBatchReader(&exported));
  require(reconstructed->schema()->Equals(*schema, true), "preserve original schema through C stream");
  int64_t id = 0;
  int64_t batches = 0;
  for (;;) {
    auto batch = checked(reconstructed->Next());
    if (!batch) break;
    require(batch->num_rows() > 0 && batch->num_rows() <= 64 &&
        batch->schema()->Equals(*schema, true), "consume bounded complete ordered batches");
    auto ids = std::static_pointer_cast<arrow::Int64Array>(batch->column(0));
    auto blob = std::static_pointer_cast<arrow::StructArray>(batch->column(1));
    auto data = std::static_pointer_cast<arrow::LargeBinaryArray>(blob->field(0));
    for (int64_t row = 0; row < batch->num_rows(); ++row, ++id) {
      require(ids->Value(row) == id && data->GetString(row) == "media-" + std::to_string(id) &&
          blob->field(1)->IsNull(row), "preserve original values and order");
    }
    ++batches;
  }
  require(id == 132 && batches == 3, "consume every original row exactly once");
  checked(reconstructed->Close());

  auto stopped = false;
  auto live = checked(LanceBlobInputReader::open({first, second}, schema, 132, bytes, pool,
      [&] { return stopped; }));
  require(checked(live->Next())->num_rows() == 64, "read initial batch");
  stopped = true;
  require(live->Next().status().IsCancelled(), "cancelled input stops before next batch");
  require(!LanceBlobInputReader::open({first, second}, schema, 132, bytes - 1, pool,
      [] { return false; }).ok(), "respect complete source byte grant");
}
}  // namespace

int main() {
  try {
    run();
    std::cout << "Managed Blob ordered Arrow C Stream, metadata, byte and cancellation grants passed\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
