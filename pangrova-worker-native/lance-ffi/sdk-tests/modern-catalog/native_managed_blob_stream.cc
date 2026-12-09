// Positive SDK oracle: the same production Native immutable IPC reader crosses
// the Arrow C Stream boundary into the publisher-pinned official SDK.
#include "engine/resource/FileContentIdentity.h"
#include "lance/LanceBlobInputReader.h"
#include "lance/LanceBlobInputSpool.h"

#include <arrow/c/abi.h>
#include <arrow/c/bridge.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <arrow/memory_pool.h>

#include <algorithm>
#include <array>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>

namespace {
pangrova::resource::TabularRangeFile inputFile(const char* path, uint64_t rows) {
  std::ifstream source(path, std::ios::binary);
  std::array<char, 64 * 1024> scratch{};
  auto identity = pangrova::resource::inspectFileContent(source, scratch);
  return {path, identity.size, std::move(identity.sha256), rows, 0, rows};
}
}  // namespace

extern "C" int open_ordinary_blob(
    const char* first, const char* second, ArrowArrayStream* out) {
  try {
    auto source = arrow::io::ReadableFile::Open(first).ValueOrDie();
    auto schema = arrow::ipc::RecordBatchStreamReader::Open(source).ValueOrDie()->schema();
    auto one = inputFile(first, 66);
    auto two = inputFile(second, 66);
    auto pool = std::make_shared<arrow::ProxyMemoryPool>(arrow::default_memory_pool());
    auto reader = pangrova::lance::LanceBlobInputReader::open({one, two}, schema,
        132, one.size_bytes + two.size_bytes, pool, [] { return false; }).ValueOrDie();
    auto status = arrow::ExportRecordBatchReader(std::move(reader), out);
    if (!status.ok()) throw std::runtime_error(status.ToString());
    return 0;
  } catch (const std::exception& failure) {
    std::cerr << failure.what() << std::endl;
    return -1;
  }
}

// Run this fixture in an independent C++ Arrow process, as the production
// Native Worker does. PyArrow's Python extension registry must not determine
// how the actual frozen Arrow logical schema is restored from Velox columns.
extern "C" int stage_ordinary_wide_blob(const char* first, const char* second,
    const char* logical_schema, const char* private_directory) {
  try {
    auto logical = arrow::ipc::RecordBatchStreamReader::Open(
        arrow::io::ReadableFile::Open(logical_schema).ValueOrDie()).ValueOrDie()->schema();
    auto pool = std::make_shared<arrow::ProxyMemoryPool>(arrow::default_memory_pool());
    const std::filesystem::path root(private_directory);
    std::filesystem::create_directory(root);
    size_t ordinal = 0;
    for (const char* path : {first, second}) {
      auto physical = arrow::ipc::RecordBatchStreamReader::Open(
          arrow::io::ReadableFile::Open(path).ValueOrDie()).ValueOrDie();
      auto directory = root / ("input-" + std::to_string(ordinal++));
      std::filesystem::create_directory(directory);
      constexpr uint64_t bound = 4 * 1024 * 1024;
      pangrova::lance::LanceBlobInputSpool spool(directory, logical, pool.get(),
          66, bound, bound, 1, [] { return false; }, physical->schema());
      while (auto batch = physical->Next().ValueOrDie()) {
        // Use nonzero source offsets on the description/media as well as the
        // Blob field; preserve their exact order and NULL masks.
        const auto first_rows = std::min<int64_t>(17, batch->num_rows());
        spool.appendPhysical(batch->Slice(0, first_rows));
        if (first_rows < batch->num_rows()) {
          spool.appendPhysical(batch->Slice(first_rows, batch->num_rows() - first_rows));
        }
      }
      auto files = spool.finish();
      if (files.size() != 1 || files.front().row_count != 66) {
        throw std::runtime_error("Ordinary original Blob fixture did not preserve its whole input");
      }
    }
    if (pool->bytes_allocated() != 0) throw std::runtime_error("Ordinary spool retained scratch allocation");
    return 0;
  } catch (const std::exception& failure) {
    std::cerr << failure.what() << std::endl;
    return -1;
  }
}
