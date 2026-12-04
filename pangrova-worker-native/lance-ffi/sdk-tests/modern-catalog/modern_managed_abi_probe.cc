// Independent C++ consumer of the ordinary canonical Dataset C ABI.
// Fixture membership, partition and exact original bytes were generated
// from the official SDK by the positive Rust integration test.
#include "lance_c_ffi.h"
#include <arrow/c/abi.h>

#include <array>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

void require(bool condition, const char* message) {
  if (!condition) {
    const auto* detail = lance_ffi_last_error();
    throw std::runtime_error(std::string(message) + (detail ? std::string(": ") + detail : ""));
  }
}

std::vector<uint8_t> bytes(const std::filesystem::path& path) {
  std::ifstream file(path, std::ios::binary | std::ios::ate);
  require(static_cast<bool>(file), "Cannot open official fixture bytes");
  const auto size = file.tellg();
  require(size > 0, "Official fixture bytes are empty");
  std::vector<uint8_t> data(static_cast<size_t>(size));
  file.seekg(0);
  file.read(reinterpret_cast<char*>(data.data()), size);
  require(static_cast<bool>(file), "Cannot read complete official fixture");
  return data;
}

struct Page {
  LanceCBuffer value{};
  ~Page() { if (value.data) lance_ffi_buffer_free(value); }
};

struct Batch {
  ArrowArray array{};
  ArrowSchema schema{};
  ~Batch() {
    if (array.release) array.release(&array);
    if (schema.release) schema.release(&schema);
  }
};

int64_t int64_value(const ArrowArray& array, const ArrowSchema& schema, const char* name) {
  require(array.length == 1 && array.offset >= 0 && array.n_buffers == 2 &&
              array.buffers && array.buffers[1] && array.null_count == 0 &&
              schema.format && std::string(schema.format) == "l" &&
              schema.name && std::string(schema.name) == name,
          "Expected exact non-null int64 Arrow child");
  int64_t result{};
  const auto* values = static_cast<const uint8_t*>(array.buffers[1]);
  std::memcpy(&result, values + sizeof(result) * static_cast<size_t>(array.offset), sizeof(result));
  return result;
}

void verify(const std::filesystem::path& scope, bool positions_only) {
  const auto binding = bytes(scope / "binding.pb");
  const auto request = bytes(scope / "request.pb");
  const auto expected_page = bytes(scope / "page.pb");
  const auto split = bytes(scope / "split.pb");
  std::ifstream descriptor(scope / "dataset.txt");
  std::string dataset;
  uint64_t version{};
  require(static_cast<bool>(std::getline(descriptor, dataset)) &&
              static_cast<bool>(descriptor >> version) && !dataset.empty() && version != 0,
          "Invalid original Dataset descriptor");

  std::unique_ptr<LanceCStorage, decltype(&lance_ffi_storage_close)> storage(
      lance_ffi_storage_open(binding.data(), binding.size()), lance_ffi_storage_close);
  require(storage != nullptr, "Cannot open ordinary Dataset storage owner");
  Page page;
  require(lance_ffi_scan_partitions(storage.get(), request.data(), request.size(), &page.value) == 0,
          "Official Dataset partition enumeration failed");
  require(page.value.len == expected_page.size() && page.value.data &&
              std::memcmp(page.value.data, expected_page.data(), expected_page.size()) == 0,
          "Exact canonical partition page differs");

  std::unique_ptr<LanceCReader, decltype(&lance_ffi_reader_close)> reader(
      lance_ffi_reader_open(storage.get(), dataset.c_str(), version, split.data(), split.size(), 0),
      lance_ffi_reader_close);
  require(reader != nullptr, "Cannot open ordinary exact Dataset partition");
  storage.reset();  // The real reader retains its storage owner.
  constexpr const char* position = "$pangrova$row_position";
  const std::array<const char*, 2> columns{"id", position};
  require(lance_ffi_reader_set_projection(reader.get(), columns.data() + (positions_only ? 1 : 0),
                                          positions_only ? 1 : 2) == 0,
          "Cannot select the ordinary read projection");
  std::vector<int64_t> ids, positions;
  while (true) {
    Batch batch;
    const auto status = lance_ffi_reader_next(reader.get(), &batch.array, &batch.schema, 1);
    if (status == 0) break;
    const auto expected_children = positions_only ? 1 : 2;
    require(status == 1 && batch.array.length == 1 &&
                batch.array.n_children == expected_children &&
                batch.schema.n_children == expected_children &&
                batch.array.children && batch.schema.children,
            "Ordinary Dataset Arrow batch differs");
    if (!positions_only) {
      ids.push_back(int64_value(*batch.array.children[0], *batch.schema.children[0], "id"));
    }
    const auto position_index = positions_only ? 0 : 1;
    positions.push_back(int64_value(*batch.array.children[position_index],
                                    *batch.schema.children[position_index], position));
  }

  if (positions_only) {
    require(ids.empty() && positions == std::vector<int64_t>{0, 2},
            "Deleted historical Dataset visible row positions differ");
  } else {
    require(ids == std::vector<int64_t>{std::numeric_limits<int64_t>::min(), 7,
                                       std::numeric_limits<int64_t>::max()} &&
                positions == std::vector<int64_t>{0, 1, 2},
            "Original historical Dataset values or row positions differ");
  }
}

}  // namespace

int main(int argc, char** argv) {
  try {
    if (argc != 2) throw std::runtime_error("Usage: modern-managed-abi-probe <fixture-root>");
    require(lance_ffi_runtime_init() == 0, "Cannot initialize official Lance runtime");
    const std::filesystem::path root(argv[1]);
    verify(root / "legacy-dataset", false);
    verify(root / "legacy-deleted-dataset", true);
    lance_ffi_runtime_shutdown();
    std::cout << "Official ordinary Dataset C++ ABI: 2 exact pages, 5 visible rows, positions preserved\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
