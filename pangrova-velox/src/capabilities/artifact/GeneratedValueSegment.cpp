// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "capabilities/artifact/GeneratedValueSegment.h"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <limits>
#include <stdexcept>

#include "vector/ann/BinaryIndexIo.h"
#include "capabilities/artifact/RowLocatorSidecar.h"

namespace pangrova::artifact {
namespace {

constexpr std::array<char, 8> kMagic{'P', 'G', 'G', 'E', 'N', 'V', '0', '2'};
constexpr std::array<char, 8> kWitnessMagic{'P', 'G', 'G', 'E', 'N', 'V', '0', '3'};
constexpr uint64_t kWitnessBytes = 33;
constexpr uint64_t kHeaderBytes = 8 + 4 + 4 + 4 + 4 + 8;
constexpr uint32_t kValidityEncoding = 1;

uint64_t payloadBytes(uint64_t rows, uint32_t dimension) {
  if (rows == 0 || dimension == 0 ||
      rows > std::numeric_limits<uint64_t>::max() / dimension ||
      rows * dimension > std::numeric_limits<uint64_t>::max() / sizeof(float)) {
    throw std::invalid_argument("Invalid generated-value segment dimensions");
  }
  return rows * dimension * sizeof(float);
}

uint64_t bitmapBytes(uint64_t rows) { return rows / 8 + (rows % 8 != 0); }

void requireValue(float value, bool valid) {
  if (!std::isfinite(value) ||
      (!valid && std::bit_cast<uint32_t>(value) != 0)) {
    throw std::invalid_argument(
        "Generated-value payload must be finite, with "
        "positive zero for NULL rows");
  }
}

void requireReadValue(float value, bool valid) {
  if (!std::isfinite(value) ||
      (!valid && std::bit_cast<uint32_t>(value) != 0)) {
    throw std::runtime_error(
        "Generated-value segment has a non-finite or non-canonical NULL payload");
  }
}

struct SegmentHeader {
  uint32_t dimension;
  uint64_t rows;
  uint64_t bitmap_bytes;
  uint64_t payload_bytes;
  uint64_t witness_offset;
};

SegmentHeader readHeader(std::ifstream& input, const std::string& path,
    uint64_t expected_rows, uint32_t expected_dimension, uint64_t max_bytes,
    uint32_t expected_version = GeneratedValueSegment::kSchemaVersion) {
  const bool witnessed = expected_version == GeneratedValueSegment::kInputWitnessSchemaVersion;
  if ((!witnessed && expected_version != GeneratedValueSegment::kSchemaVersion) ||
      path.empty() || expected_rows == 0 || expected_dimension == 0 ||
      expected_dimension > GeneratedValueSegment::kMaxDimension || max_bytes < kHeaderBytes) {
    throw std::invalid_argument("Invalid generated-value read contract");
  }
  const uint64_t file_size = std::filesystem::file_size(path);
  if (file_size > max_bytes || file_size < kHeaderBytes ||
      file_size > static_cast<uint64_t>(std::numeric_limits<std::streamoff>::max())) {
    throw std::runtime_error("Generated-value segment exceeds its byte grant or is truncated");
  }
  if (!input) throw std::runtime_error("Cannot open generated-value segment: " + path);
  std::array<char, 8> magic{};
  input.read(magic.data(), static_cast<std::streamsize>(magic.size()));
  uint32_t version, kind, dimension, encoding;
  uint64_t rows;
  if (!input || magic != (witnessed ? kWitnessMagic : kMagic) || !vector::ann::readUint32(input, version) ||
      !vector::ann::readUint32(input, kind) ||
      version != expected_version ||
      kind != GeneratedValueSegment::kFloatVectorKind ||
      !vector::ann::readUint32(input, dimension) ||
      !vector::ann::readUint32(input, encoding) ||
      !vector::ann::readUint64(input, rows)) {
    throw std::runtime_error("Unsupported generated-value segment contract");
  }
  const uint64_t payload = payloadBytes(rows, dimension);
  const uint64_t bitmap = bitmapBytes(rows);
  if (encoding != kValidityEncoding || rows != expected_rows ||
      dimension != expected_dimension ||
      payload > std::numeric_limits<uint64_t>::max() - kHeaderBytes - bitmap ||
      (witnessed && rows > (std::numeric_limits<uint64_t>::max() - kHeaderBytes - bitmap - payload) / kWitnessBytes) ||
      file_size != kHeaderBytes + bitmap + payload + (witnessed ? rows * kWitnessBytes : 0)) {
    throw std::runtime_error("Generated-value segment row count, dimension or size mismatch");
  }
  return {dimension, rows, bitmap, payload, witnessed ? kHeaderBytes + bitmap + payload : 0};
}

void seek(std::ifstream& input, uint64_t offset) {
  input.seekg(static_cast<std::streamoff>(offset));
  if (!input) throw std::runtime_error("Cannot seek exact generated-value segment");
}

template <typename T>
void readCells(std::ifstream& input, std::span<T> destination) {
  if (!vector::ann::readLittleEndianArray<T>(input, destination)) {
    throw std::runtime_error("Generated-value segment is truncated");
  }
}

void requireBitmapPadding(std::span<const uint8_t> bitmap, uint64_t rows) {
  if (rows % 8 != 0 && (bitmap.back() >> (rows % 8)) != 0) {
    throw std::runtime_error("Generated-value validity bitmap is non-canonical");
  }
}

void requireWitness(const GeneratedValueInputWitness& witness, bool value_valid) {
  if (witness.present > 1 ||
      (!witness.present && (value_valid ||
          std::any_of(witness.sha256.begin(), witness.sha256.end(), [](uint8_t b) { return b != 0; })))) {
    throw std::invalid_argument("Generated-value input witness is not canonical");
  }
}

GeneratedValueInputWitness decodeWitness(std::span<const uint8_t> bytes) {
  GeneratedValueInputWitness result;
  result.present = bytes[0];
  std::copy_n(bytes.begin() + 1, result.sha256.size(), result.sha256.begin());
  return result;
}

void writeSegment(const std::string& path,
                                  std::span<const float> values,
                                  std::span<const uint8_t> validity,
                                  uint64_t row_count, uint32_t dimension,
                                  const std::function<void()>& checkpoint,
                                  std::span<const GeneratedValueInputWitness> witnesses,
                                  uint32_t version) {
  const bool witnessed = version == GeneratedValueSegment::kInputWitnessSchemaVersion;
  const auto payload = payloadBytes(row_count, dimension);
  if (path.empty() || dimension > GeneratedValueSegment::kMaxDimension ||
      payload / sizeof(float) != values.size() || validity.size() != row_count ||
      payload > std::numeric_limits<uint64_t>::max() - kHeaderBytes - bitmapBytes(row_count) ||
      (witnessed && (witnesses.size() != row_count ||
          row_count > (std::numeric_limits<uint64_t>::max() - kHeaderBytes - bitmapBytes(row_count) - payload) /
              kWitnessBytes)) || (!witnessed && !witnesses.empty())) {
    throw std::invalid_argument(
        "Generated-value segment path, row count or dimension is invalid");
  }
  for (size_t row = 0; row < validity.size(); ++row) {
    if ((row % 8192) == 0 && checkpoint) checkpoint();
    if (witnessed) requireWitness(witnesses[row], validity[row] != 0);
    if (validity[row] > 1) {
      throw std::invalid_argument(
          "Generated-value validity must contain only 0 or 1");
    }
  }
  for (size_t index = 0; index < values.size(); ++index) {
    if ((index % 16'384) == 0 && checkpoint) checkpoint();
    requireValue(values[index], validity[index / dimension] != 0);
  }
  if (checkpoint) checkpoint();
  std::ofstream output(path, std::ios::binary | std::ios::trunc);
  if (!output) {
    throw std::runtime_error("Cannot create generated-value segment: " + path);
  }
  const auto& magic = witnessed ? kWitnessMagic : kMagic;
  output.write(magic.data(), static_cast<std::streamsize>(magic.size()));
  vector::ann::writeUint32(output, version);
  vector::ann::writeUint32(output, GeneratedValueSegment::kFloatVectorKind);
  vector::ann::writeUint32(output, dimension);
  vector::ann::writeUint32(output, kValidityEncoding);
  vector::ann::writeUint64(output, row_count);
  const auto live = [&] { if (checkpoint) checkpoint(); };
  // All validity and payload values were validated before creating the
  // output. Pack the same little-endian bitmap in a fixed window; even a
  // large source object no longer allocates another row-proportional array.
  std::array<uint8_t, 8 * 1024> validity_window{};
  for (size_t first = 0; first < validity.size();) {
    live();
    const size_t count = std::min(validity_window.size() * 8, validity.size() - first);
    auto bitmap = std::span<uint8_t>(validity_window).first(static_cast<size_t>(bitmapBytes(count)));
    std::fill(bitmap.begin(), bitmap.end(), 0);
    for (size_t row = 0; row < count; ++row) {
      bitmap[row / 8] |= static_cast<uint8_t>(validity[first + row] << (row % 8));
    }
    if (!vector::ann::writeLittleEndianArray<uint8_t>(output, bitmap, live)) {
      throw std::runtime_error("Failed to write generated-value segment: " + path);
    }
    first += count;
  }
  if (!vector::ann::writeLittleEndianArray<float>(output, values, live)) {
    throw std::runtime_error("Failed to write generated-value segment: " + path);
  }
  if (witnessed) {
    std::array<uint8_t, kWitnessBytes * 1024> window{};
    for (size_t first = 0; first < witnesses.size();) {
      live();
      const size_t count = std::min<size_t>(1024, witnesses.size() - first);
      for (size_t i = 0; i < count; ++i) {
        const auto& witness = witnesses[first + i];
        window[i * kWitnessBytes] = witness.present;
        std::copy(witness.sha256.begin(), witness.sha256.end(), window.begin() + i * kWitnessBytes + 1);
      }
      if (!vector::ann::writeLittleEndianArray<uint8_t>(output,
              std::span<uint8_t>(window).first(count * kWitnessBytes), live)) {
        throw std::runtime_error("Failed to write generated-value input witness");
      }
      first += count;
    }
  }
  live();
  output.flush();
  if (!output.good()) {
    throw std::runtime_error("Failed to flush generated-value segment: " + path);
  }
  output.close();
  if (!output.good() || std::filesystem::file_size(path) != kHeaderBytes + bitmapBytes(row_count) + values.size_bytes() +
          (witnessed ? row_count * kWitnessBytes : 0)) {
    throw std::runtime_error("Generated-value segment closure or byte size differs: " + path);
  }
  live();
}

}  // namespace

void GeneratedValueSegment::write(const std::string& path, std::span<const float> values,
    std::span<const uint8_t> validity, uint64_t row_count, uint32_t dimension,
    const std::function<void()>& checkpoint) {
  writeSegment(path, values, validity, row_count, dimension, checkpoint, {}, kSchemaVersion);
}

void GeneratedValueSegment::writeWithInputWitnesses(const std::string& path, std::span<const float> values,
    std::span<const uint8_t> validity, uint64_t row_count, uint32_t dimension,
    std::span<const GeneratedValueInputWitness> input_witnesses, const std::function<void()>& checkpoint) {
  writeSegment(path, values, validity, row_count, dimension, checkpoint,
      input_witnesses, kInputWitnessSchemaVersion);
}

GeneratedValueSegmentReader::GeneratedValueSegmentReader(
    const std::string& path, uint64_t expected_rows, uint32_t expected_dimension, uint64_t max_bytes,
    uint32_t expected_schema_version)
    : input_(path, std::ios::binary) {
  const auto header = readHeader(input_, path, expected_rows, expected_dimension, max_bytes, expected_schema_version);
  dimension_ = header.dimension;
  rows_ = header.rows;
  bitmap_bytes_ = header.bitmap_bytes;
  witness_offset_ = header.witness_offset;
}

void GeneratedValueSegmentReader::validateAll(const std::function<void()>& checkpoint) {
  // One small validity window and one payload window, independent of source
  // row count or vector width. The same immutable cache file is retained.
  std::array<uint8_t, 8 * 1024> validity{};
  std::array<float, 64 * 1024 / sizeof(float)> payload{};
  for (uint64_t first = 0; first < rows_;) {
    if (checkpoint) checkpoint();
    const uint64_t count = std::min<uint64_t>(validity.size() * 8, rows_ - first);
    auto bitmap = std::span<uint8_t>(validity).first(static_cast<size_t>(bitmapBytes(count)));
    seek(input_, kHeaderBytes + first / 8);
    readCells(input_, bitmap);
    requireBitmapPadding(bitmap, count);
    if (checkpoint) checkpoint();
    seek(input_, kHeaderBytes + bitmap_bytes_ + first * dimension_ * sizeof(float));
    const uint64_t cells = count * dimension_;
    for (uint64_t consumed = 0; consumed < cells;) {
      if (checkpoint) checkpoint();
      auto window = std::span<float>(payload).first(static_cast<size_t>(
          std::min<uint64_t>(payload.size(), cells - consumed)));
      readCells(input_, window);
      if (checkpoint) checkpoint();
      // A payload window can start or end inside a vector. Resolve its
      // first row once, then reuse each validity bit for that row's cells.
      auto row = consumed / dimension_;
      auto column = static_cast<size_t>(consumed % dimension_);
      for (size_t index = 0; index < window.size(); ++row) {
        const auto run = std::min(window.size() - index, dimension_ - column);
        const bool valid = ((bitmap[row / 8] >> (row % 8)) & 1U) != 0;
        for (float value : window.subspan(index, run)) requireReadValue(value, valid);
        index += run;
        column = 0;
      }
      consumed += window.size();
    }
    if (witness_offset_) {
      std::array<uint8_t, kWitnessBytes * 1024> witness_window{};
      seek(input_, witness_offset_ + first * kWitnessBytes);
      for (uint64_t consumed = 0; consumed < count;) {
        if (checkpoint) checkpoint();
        const auto selected = std::min<uint64_t>(1024, count - consumed);
        auto window = std::span<uint8_t>(witness_window).first(selected * kWitnessBytes);
        readCells(input_, window);
        for (uint64_t i = 0; i < selected; ++i) {
          const auto row = consumed + i;
          requireWitness(decodeWitness(window.subspan(i * kWitnessBytes, kWitnessBytes)),
              ((bitmap[row / 8] >> (row % 8)) & 1U) != 0);
        }
        consumed += selected;
      }
    }
    first += count;
  }
  if (checkpoint) checkpoint();
}

GeneratedValueInputWitness GeneratedValueSegmentReader::readInputWitness(uint64_t ordinal,
    const std::function<void()>& checkpoint) {
  bool output_present = false;
  return readInputWitnessWithValidity(ordinal, output_present, checkpoint);
}

GeneratedValueInputWitness GeneratedValueSegmentReader::readInputWitnessWithValidity(uint64_t ordinal,
    bool& output_present, const std::function<void()>& checkpoint) {
  if (!witness_offset_ || ordinal >= rows_) {
    throw std::invalid_argument("No exact generated-value input witness for this row");
  }
  if (checkpoint) checkpoint();
  std::array<uint8_t, 1> bitmap{};
  seek(input_, kHeaderBytes + ordinal / 8);
  readCells(input_, std::span<uint8_t>(bitmap));
  if (ordinal / 8 == bitmap_bytes_ - 1) requireBitmapPadding(bitmap, rows_);
  std::array<uint8_t, kWitnessBytes> encoded{};
  seek(input_, witness_offset_ + ordinal * kWitnessBytes);
  readCells(input_, std::span<uint8_t>(encoded));
  auto witness = decodeWitness(encoded);
  output_present = ((bitmap[0] >> (ordinal % 8)) & 1U) != 0;
  requireWitness(witness, output_present);
  if (checkpoint) checkpoint();
  return witness;
}

void GeneratedValueSegmentReader::readInputRoster(const std::string& pinned_locator_path,
    std::span<GeneratedValueRowWitness> destination, const std::function<void()>& checkpoint) {
  if (!checkpoint || !witness_offset_ || rows_ == 0 || rows_ > kMaximumWitnessRows ||
      destination.size() != rows_) {
    throw std::invalid_argument("Generated-value witness roster must cover the bounded original source");
  }
  checkpoint();
  // Validate the complete original vector payload before any digest-only
  // evidence leaves this reader. Both paths are already checksum-pinned.
  validateAll(checkpoint);
  std::array<uint64_t, kMaximumWitnessRows> positions{};
  auto selected = std::span<uint64_t>(positions).first(destination.size());
  artifact::RowLocatorSidecar::readExactPhysicalRowPositions(pinned_locator_path, selected, checkpoint);
  auto sorted = positions;
  auto ordered = std::span<uint64_t>(sorted).first(destination.size());
  std::sort(ordered.begin(), ordered.end());
  if (std::adjacent_find(ordered.begin(), ordered.end()) != ordered.end() ||
      ordered.back() > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
    throw std::invalid_argument("Generated-value witness roster has duplicate or invalid physical positions");
  }
  std::array<GeneratedValueRowWitness, kMaximumWitnessRows> result{};
  for (size_t ordinal = 0; ordinal < destination.size(); ++ordinal) {
    auto& row = result[ordinal];
    row.physical_row_position = selected[ordinal];
    row.input = readInputWitnessWithValidity(ordinal, row.output_present, checkpoint);
  }
  checkpoint();
  // No partial result is observable on malformed input, cancellation or I/O failure.
  std::copy_n(result.begin(), destination.size(), destination.begin());
}

size_t GeneratedValueSegmentReader::maxRowsPerRead() const noexcept {
  return std::max<size_t>(1, 64 * 1024 / (dimension_ * sizeof(float)));
}

void GeneratedValueSegmentReader::readRows(uint64_t first, size_t count,
    std::span<float> destination, const std::function<void(size_t, bool)>& validity,
    const std::function<void()>& checkpoint) {
  if (!validity || first >= rows_ || count == 0 || count > maxRowsPerRead() ||
      count > rows_ - first || destination.size() != count * dimension_) {
    throw std::invalid_argument("Generated-value selected rows differ from their exact bounds");
  }
  if (checkpoint) checkpoint();
  // Even for 1-D vectors, one 64KiB payload run has at most 16,384 rows.
  // One extra validity byte handles a non-byte-aligned initial ordinal.
  std::array<uint8_t, 2049> bitmap{};
  const auto first_byte = first / 8;
  const auto last_byte = (first + count - 1) / 8;
  auto selected = std::span<uint8_t>(bitmap).first(
      static_cast<size_t>(last_byte - first_byte + 1));
  seek(input_, kHeaderBytes + first_byte);
  readCells(input_, selected);
  if (last_byte == bitmap_bytes_ - 1) requireBitmapPadding(selected, rows_);
  if (checkpoint) checkpoint();
  seek(input_, kHeaderBytes + bitmap_bytes_ + first * dimension_ * sizeof(float));
  readCells(input_, destination);
  if (checkpoint) checkpoint();
  for (size_t row = 0; row < count; ++row) {
    if (checkpoint) checkpoint();
    const auto bit = first % 8 + row;
    const bool valid = ((selected[bit / 8] >> (bit % 8)) & 1U) != 0;
    for (float value : destination.subspan(row * dimension_, dimension_)) requireReadValue(value, valid);
    validity(row, valid);
  }
}

bool GeneratedValueSegmentReader::readRow(uint64_t ordinal, std::span<float> destination,
    const std::function<void()>& checkpoint) {
  bool valid = false;
  readRows(ordinal, 1, destination, [&](size_t, bool value) { valid = value; }, checkpoint);
  return valid;
}

GeneratedValueSegmentData GeneratedValueSegment::read(
    const std::string& path, uint64_t expected_rows,
    uint32_t expected_dimension, uint64_t max_bytes) {
  std::ifstream input(path, std::ios::binary);
  const auto header = readHeader(input, path, expected_rows, expected_dimension, max_bytes);
  GeneratedValueSegmentData result;
  result.dimension = header.dimension;
  result.row_count = header.rows;
  if (header.rows > result.validity.max_size() ||
      header.payload_bytes / sizeof(float) > result.values.max_size()) {
    throw std::runtime_error("Generated-value segment exceeds addressable allocation");
  }
  std::vector<uint8_t> bitmap(static_cast<size_t>(header.bitmap_bytes));
  readCells(input, std::span<uint8_t>(bitmap));
  requireBitmapPadding(bitmap, header.rows);
  result.validity.resize(static_cast<size_t>(header.rows));
  for (size_t row = 0; row < result.validity.size(); ++row) {
    result.validity[row] = (bitmap[row / 8] >> (row % 8)) & 1U;
  }
  result.values.resize(static_cast<size_t>(header.payload_bytes / sizeof(float)));
  readCells(input, std::span<float>(result.values));
  for (size_t index = 0; index < result.values.size(); ++index) {
    requireReadValue(result.values[index], result.validity[index / header.dimension] != 0);
  }
  return result;
}

}  // namespace pangrova::artifact
