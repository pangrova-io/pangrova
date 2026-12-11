// Independent consumer of the compiled production schema observation ABI.
// The actual pinned SDK and versioned provider fixture create both original
// requests and results. This process performs only read-only observations.
#include "lance_c_ffi.h"

#include <algorithm>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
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
  require(static_cast<bool>(file), "Cannot open genuine schema evolution fixture");
  const auto size = file.tellg();
  require(size > 0 && size <= 16 * 1024 * 1024, "Invalid bounded schema observation fixture");
  std::vector<uint8_t> data(static_cast<size_t>(size));
  file.seekg(0);
  file.read(reinterpret_cast<char*>(data.data()), size);
  require(static_cast<bool>(file), "Cannot read complete schema evolution fixture");
  return data;
}

struct Page {
  LanceCBuffer value{};
  ~Page() { if (value.data) lance_ffi_buffer_free(value); }
};

void verify(const std::filesystem::path& root, int version) {
  const auto binding = bytes(root / "binding.pb");
  const auto name = "observe-" + std::to_string(version);
  const auto observation = bytes(root / (name + "-request.pb"));
  const auto expected = bytes(root / (name + "-result.pb"));
  std::unique_ptr<LanceCStorage, decltype(&lance_ffi_storage_close)> storage(
      lance_ffi_storage_open(binding.data(), binding.size()), lance_ffi_storage_close);
  require(storage != nullptr, "Cannot open independent schema observation storage");
  Page result;
  require(lance_ffi_observe_schema_mutation(storage.get(), observation.data(), observation.size(),
      &result.value) == 0, "Official archived Native schema observation failed");
  require(result.value.data && result.value.len == expected.size() &&
      std::memcmp(result.value.data, expected.data(), expected.size()) == 0,
      "Native archive observation differs from actual retained SDK candidate");
}

void verify_retained(const std::filesystem::path& root) {
  const auto binding = bytes(root / "binding.pb");
  const auto accepted = bytes(root / "retained-accepted.pb");
  std::unique_ptr<LanceCStorage, decltype(&lance_ffi_storage_close)> storage(
      lance_ffi_storage_open(binding.data(), binding.size()), lance_ffi_storage_close);
  require(storage != nullptr, "Cannot reopen original retained S3 storage");
  size_t count = 0;
  std::ifstream countFile(root / "retained-count.txt");
  require(static_cast<bool>(countFile >> count) && count == 2, "Actual retained S3 member inventory differs");
  for (size_t index = 0; index < count; ++index) {
    const auto name = "retained-" + std::to_string(index);
    const auto receipt = bytes(root / (name + "-receipt.pb"));
    const auto expected = bytes(root / (name + "-bytes.bin"));
    const auto version = bytes(root / (name + "-version.txt"));
    std::unique_ptr<LanceCVersionReader, decltype(&lance_ffi_version_reader_close)> reader(
        lance_ffi_managed_source_version_reader_open(storage.get(), accepted.data(), accepted.size(),
            receipt.data(), receipt.size()), lance_ffi_version_reader_close);
    require(reader != nullptr, "Original retained historical S3 version failed to reopen");
    LanceCObjectStat observed{};
    require(lance_ffi_version_reader_stat(reader.get(), 30000, &observed) == 0 &&
        observed.size == expected.size() && observed.version_len == version.size() &&
        std::equal(version.begin(), version.end(), observed.version),
        "Retained actual version/extent differs from its original provider receipt");
    std::vector<uint8_t> actual(expected.size());
    for (size_t offset = 0; offset < actual.size();) {
      size_t chunk = std::min<size_t>(257, actual.size() - offset);
      require(lance_ffi_version_reader_read_with_timeout(reader.get(), offset, actual.data() + offset,
          chunk, 30000) == 0, "Retained archived original S3 range returned no confirmed bytes");
      offset += chunk;
    }
    require(actual == expected, "Retained official archive bytes differ from the original member");
  }
}

}  // namespace

int main(int argc, char** argv) {
  try {
    if (argc != 2) throw std::runtime_error("Usage: modern-schema-evolution-abi-probe <fixture-root>");
    require(lance_ffi_abi_version() == 27u, "Expected single official Lance ABI27");
    require(lance_ffi_runtime_init() == 0, "Cannot initialize official Native runtime");
    verify(std::filesystem::path(argv[1]), 2);
    verify(std::filesystem::path(argv[1]), 3);
    verify(std::filesystem::path(argv[1]), 4);
    verify_retained(std::filesystem::path(argv[1]));
    lance_ffi_runtime_shutdown();
    std::cout << "Official archived ABI27 reopened actual historical S3 members and schema candidates\n";
    return 0;
  } catch (const std::exception& failure) {
    std::cerr << failure.what() << '\n';
    return 1;
  }
}
