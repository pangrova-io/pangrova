// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "capabilities/artifact/RowLocatorSidecar.h"

#include <algorithm>
#include <array>
#include <filesystem>
#include <fstream>
#include <limits>
#include <stdexcept>
#include <utility>

#include "vector/ann/BinaryIndexIo.h"

namespace pangrova::artifact {
namespace {

constexpr std::array<char, 8> kMagic{'P', 'G', 'R', 'V', 'L', 'O', 'C', '2'};
constexpr uint64_t kHeaderBytes = 8 + 4 + 4 + 8;
constexpr size_t kReadWindowEntries = 64 * 1024 / sizeof(uint64_t);

struct OpenLocators {
  std::ifstream input;
  uint64_t count;
};

OpenLocators openLocators(const std::string& path, uint64_t max_entries) {
  if (path.empty() || max_entries == 0) {
    throw std::invalid_argument("Row-locator sidecar path and max_entries must be valid");
  }
  const uint64_t file_size = std::filesystem::file_size(path);
  if (file_size < kHeaderBytes) {
    throw std::runtime_error("Row-locator sidecar is shorter than its header");
  }
  std::ifstream input(path, std::ios::binary);
  if (!input) throw std::runtime_error("Cannot open row-locator sidecar: " + path);
  std::array<char, 8> magic{};
  input.read(magic.data(), static_cast<std::streamsize>(magic.size()));
  if (!input || magic != kMagic) {
    throw std::runtime_error("Invalid row-locator sidecar magic");
  }
  uint32_t schema_version, kind;
  uint64_t count;
  if (!vector::ann::readUint32(input, schema_version) ||
      !vector::ann::readUint32(input, kind) ||
      !vector::ann::readUint64(input, count)) {
    throw std::runtime_error("Truncated row-locator sidecar header");
  }
  if (schema_version != RowLocatorSidecar::kSchemaVersion ||
      kind != RowLocatorSidecar::kPhysicalRowPositionKind) {
    throw std::runtime_error("Unsupported row-locator sidecar contract");
  }
  if (count == 0 || count > max_entries ||
      count > (std::numeric_limits<uint64_t>::max() - kHeaderBytes) / sizeof(uint64_t) ||
      file_size != kHeaderBytes + count * sizeof(uint64_t)) {
    throw std::runtime_error("Invalid row-locator sidecar entry count or size");
  }
  return {std::move(input), count};
}

void readPositions(OpenLocators& opened, std::span<uint64_t> positions,
    const std::function<void()>& checkpoint) {
  if (positions.size() != opened.count) {
    throw std::runtime_error("Row-locator sidecar count differs from its selected rows");
  }
  while (!positions.empty()) {
    if (checkpoint) checkpoint();
    auto window = positions.first(std::min(kReadWindowEntries, positions.size()));
    if (!vector::ann::readLittleEndianArray<uint64_t>(opened.input, window)) {
      throw std::runtime_error("Truncated row-locator sidecar payload");
    }
    if (checkpoint) checkpoint();
    positions = positions.subspan(window.size());
  }
}

}  // namespace

void RowLocatorSidecar::writePhysicalRowPositions(
    const std::string& path,
    std::span<const uint64_t> row_positions,
    const std::function<void()>& checkpoint) {
  if (path.empty() || row_positions.empty() ||
      row_positions.size() > (std::numeric_limits<uint64_t>::max() - kHeaderBytes) / sizeof(uint64_t)) {
    throw std::invalid_argument("Row-locator sidecar path and positions must be bounded and nonempty");
  }
  if (checkpoint) checkpoint();
  std::ofstream output(path, std::ios::binary | std::ios::trunc);
  if (!output) throw std::runtime_error("Cannot create row-locator sidecar: " + path);
  output.write(kMagic.data(), static_cast<std::streamsize>(kMagic.size()));
  vector::ann::writeUint32(output, kSchemaVersion);
  vector::ann::writeUint32(output, kPhysicalRowPositionKind);
  vector::ann::writeUint64(output, row_positions.size());
  if (!vector::ann::writeLittleEndianArray<uint64_t>(output, row_positions, [&] {
        if (checkpoint) checkpoint();
      })) {
    throw std::runtime_error("Failed to write row-locator sidecar: " + path);
  }
  if (checkpoint) checkpoint();
  output.flush();
  if (!output.good()) throw std::runtime_error("Failed to flush row-locator sidecar: " + path);
  output.close();
  if (!output.good() || std::filesystem::file_size(path) != kHeaderBytes + row_positions.size_bytes()) {
    throw std::runtime_error("Row-locator sidecar closure or byte size differs: " + path);
  }
  if (checkpoint) checkpoint();
}

std::vector<uint64_t> RowLocatorSidecar::readPhysicalRowPositions(
    const std::string& path, uint64_t max_entries,
    const std::function<void()>& checkpoint) {
  if (checkpoint) checkpoint();
  auto opened = openLocators(path, max_entries);
  if (opened.count > std::vector<uint64_t>{}.max_size()) {
    throw std::runtime_error("Row-locator sidecar exceeds addressable allocation");
  }
  std::vector<uint64_t> positions(static_cast<size_t>(opened.count));
  readPositions(opened, positions, checkpoint);
  return positions;
}

resource::OwnerVector<uint64_t> RowLocatorSidecar::readOwnedPhysicalRowPositions(
    const std::string& path, uint64_t max_entries, resource::OwnerMemoryResource& owner,
    const std::function<void()>& checkpoint) {
  if (checkpoint) checkpoint();
  auto opened = openLocators(path, max_entries);
  resource::OwnerVector<uint64_t> positions(&owner);
  if (opened.count > positions.max_size()) {
    throw std::runtime_error("Row-locator sidecar exceeds addressable allocation");
  }
  positions.resize(static_cast<size_t>(opened.count));
  readPositions(opened, positions, checkpoint);
  return positions;
}

void RowLocatorSidecar::readExactPhysicalRowPositions(
    const std::string& path, std::span<uint64_t> destination,
    const std::function<void()>& checkpoint) {
  if (checkpoint) checkpoint();
  auto opened = openLocators(path, destination.size());
  readPositions(opened, destination, checkpoint);
}

}  // namespace pangrova::artifact
