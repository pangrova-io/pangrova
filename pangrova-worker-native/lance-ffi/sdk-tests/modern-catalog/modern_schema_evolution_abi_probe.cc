// Independent consumer of the compiled production schema observation ABI.
// The actual pinned SDK and versioned provider fixture create both original
// requests and results. This process performs only read-only observations.
#include "lance_c_ffi.h"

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

}  // namespace

int main(int argc, char** argv) {
  try {
    if (argc != 2) throw std::runtime_error("Usage: modern-schema-evolution-abi-probe <fixture-root>");
    require(lance_ffi_runtime_init() == 0, "Cannot initialize official Native runtime");
    verify(std::filesystem::path(argv[1]), 2);
    verify(std::filesystem::path(argv[1]), 3);
    verify(std::filesystem::path(argv[1]), 4);
    lance_ffi_runtime_shutdown();
    std::cout << "Official archived schema ABI reopened actual retained rename, drop and nullable addition candidates\n";
    return 0;
  } catch (const std::exception& failure) {
    std::cerr << failure.what() << '\n';
    return 1;
  }
}
