// Positive SDK oracle: the same production Native immutable IPC reader crosses
// the Arrow C Stream boundary into the publisher-pinned official SDK.
#include "engine/resource/FileContentIdentity.h"
#include "lance/LanceBlobInputReader.h"

#include <arrow/c/abi.h>
#include <arrow/c/bridge.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <arrow/memory_pool.h>

#include <array>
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
