// Actual local immutable generated values, no model or provider substitute.
#include "capabilities/artifact/GeneratedValueSegment.h"

#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <vector>

#include <sys/resource.h>

namespace {
using namespace pangrova::artifact;
constexpr uint64_t kRows = 65'537;
constexpr uint32_t kDimension = 256;
constexpr uint64_t kPayloadBytes = kRows * kDimension * sizeof(float);

void require(bool condition, const char* reason) {
  if (!condition) throw std::runtime_error(reason);
}

bool valid(uint64_t row) { return row % 7 != 0; }

float value(uint64_t row, size_t column) {
  return valid(row)
      ? static_cast<float>(static_cast<int>((row % 123) * 7 + column) % 51 - 25)
      : 0.0F;
}

void compareRow(uint64_t row, bool present, std::span<const float> values) {
  require(present == valid(row), "Generated value physical validity differs");
  for (size_t column = 0; column < values.size(); ++column) {
    require(std::bit_cast<uint32_t>(values[column]) ==
        std::bit_cast<uint32_t>(value(row, column)), "Generated value row differs from its original");
  }
}

void create(const std::string& path) {
  std::vector<float> values(kRows * kDimension);
  std::vector<uint8_t> validity(kRows);
  for (uint64_t row = 0; row < kRows; ++row) {
    validity[row] = valid(row);
    for (size_t column = 0; column < kDimension; ++column) {
      values[row * kDimension + column] = value(row, column);
    }
  }
  size_t checkpoints = 0;
  GeneratedValueSegment::write(path, values, validity, kRows, kDimension, [&] { ++checkpoints; });
  require(std::filesystem::file_size(path) == 32 + (kRows + 7) / 8 + kPayloadBytes && checkpoints > 1000,
      "Actual private generated segment byte size differs");
  std::cout << "PASS actual 64 MiB+ generated payload, " << kRows << " rows, "
            << checkpoints << " write liveness checks\n";
}

void eager(const std::string& path) {
  auto restored = GeneratedValueSegment::read(path, kRows, kDimension, std::filesystem::file_size(path));
  require(restored.row_count == kRows && restored.dimension == kDimension, "Eager generated layout differs");
  for (uint64_t row : std::array<uint64_t, 5>{0, 1, 7, 8193, kRows - 1}) {
    compareRow(row, restored.validity[row], std::span<const float>(restored.values).subspan(
        row * kDimension, kDimension));
  }
}

void selectedRows(GeneratedValueSegmentReader& reader, uint64_t first) {
  std::array<float, 64 * 1024 / sizeof(float)> output{};
  const size_t count = reader.maxRowsPerRead();
  size_t marked = 0;
  reader.readRows(first, count, output, [&](size_t relative, bool present) {
    compareRow(first + relative, present, std::span<const float>(output).subspan(relative * kDimension, kDimension));
    ++marked;
  });
  require(marked == count, "Joined generated run omitted a selected row");
}

void validateSplitRows(const std::string& path) {
  constexpr uint64_t rows = 131;
  constexpr uint32_t dimension = 257;
  constexpr uint64_t windowCells = 64 * 1024 / sizeof(float);
  std::vector<float> values(rows * dimension);
  std::vector<uint8_t> validity(rows);
  for (uint64_t row = 0; row < rows; ++row) {
    validity[row] = valid(row);
    for (size_t column = 0; column < dimension; ++column) {
      values[row * dimension + column] = value(row, column);
    }
  }
  const auto split = path + ".split";
  GeneratedValueSegment::write(split, values, validity, rows, dimension);
  const auto bytes = std::filesystem::file_size(split);
  GeneratedValueSegmentReader reader(split, rows, dimension, bytes);
  size_t checks = 0;
  reader.validateAll([&] { ++checks; });
  require(checks == 9, "Cross-window validation changed checkpoint cadence");
  std::array<float, dimension> output{};
  // The first boundary cuts a NULL row; the second cuts a valid row.
  for (uint64_t row : std::array<uint64_t, 6>{62, 63, 64, 126, 127, 128}) {
    compareRow(row, reader.readRow(row, output), output);
  }

  // A damaged sign bit in the continued NULL row is not canonical +0.
  // On-disk values are little-endian regardless of the host.
  constexpr auto continuedNullSignByte = 32 + (rows + 7) / 8
      + windowCells * sizeof(float) + sizeof(float) - 1;
  {
    std::fstream damaged(split, std::ios::binary | std::ios::in | std::ios::out);
    damaged.seekp(continuedNullSignByte);
    damaged.put(static_cast<char>(0x80));
    require(static_cast<bool>(damaged), "Cannot write the local damaged-cell fixture");
  }
  bool rejected = false;
  try {
    GeneratedValueSegmentReader reopened(split, rows, dimension, bytes);
    reopened.validateAll();
  } catch (const std::runtime_error& failure) {
    rejected = std::string_view(failure.what()).find("non-canonical NULL") != std::string_view::npos;
  }
  require(rejected, "Continued NULL row accepted a non-canonical cell");
  std::cout << "PASS mixed NULL/valid rows across unaligned payload windows and exact checkpoint cadence\n";
}

void bounded(const std::string& path) {
  const uint64_t bytes = std::filesystem::file_size(path);
  GeneratedValueSegmentReader validator(path, kRows, kDimension, bytes);
  require(validator.rowCount() == kRows && validator.dimension() == kDimension &&
      validator.maxRowsPerRead() == 64, "Generated reader geometry differs");
  size_t checks = 0;
  struct OrdinaryStop {};
  bool stopped = false;
  try {
    validator.validateAll([&] {
      if (++checks == 9) throw OrdinaryStop{};
    });
  } catch (const OrdinaryStop&) {
    stopped = true;
  }
  require(stopped, "Ordinary stopped local validation became complete");
  size_t completeChecks = 0;
  validator.validateAll([&] { ++completeChecks; });
  require(completeChecks > 2000, "Complete generated validation omitted its bounded payload checks");

  std::array<float, kDimension> row{};
  for (uint64_t ordinal : std::array<uint64_t, 5>{0, 1, 7, 8193, kRows - 1}) {
    compareRow(ordinal, validator.readRow(ordinal, row), row);
  }
  // The actual local immutable file can be read by independent drivers
  // without sharing mutable cursors or retaining its resident matrix.
  std::array<std::exception_ptr, 2> failure;
  std::array<std::jthread, 2> drivers;
  for (size_t i = 0; i < drivers.size(); ++i) {
    drivers[i] = std::jthread([&, i] {
      try {
        GeneratedValueSegmentReader reader(path, kRows, kDimension, bytes);
        selectedRows(reader, i == 0 ? 3 : 65'001);
        std::array<float, kDimension> selected{};
        const uint64_t ordinal = i == 0 ? kRows - 1 : 14;
        compareRow(ordinal, reader.readRow(ordinal, selected), selected);
      } catch (...) {
        failure[i] = std::current_exception();
      }
    });
  }
  for (auto& driver : drivers) driver.join();
  for (const auto& error : failure) if (error) std::rethrow_exception(error);

  // A naturally wider vector remains one selected row and never retains a
  // source-wide matrix. Its output storage is the caller's allocation.
  const auto wide = path + ".wide";
  constexpr uint32_t dimension = GeneratedValueSegment::kMaxDimension;
  std::vector<float> values(2 * dimension, 0);
  std::fill_n(values.begin(), dimension, 3.25F);
  GeneratedValueSegment::write(wide, values, std::array<uint8_t, 2>{1, 0}, 2, dimension);
  GeneratedValueSegmentReader wideReader(wide, 2, dimension, std::filesystem::file_size(wide));
  wideReader.validateAll();
  std::vector<float> output(dimension);
  require(wideReader.maxRowsPerRead() == 1 && wideReader.readRow(0, output) &&
      std::all_of(output.begin(), output.end(), [](float v) { return v == 3.25F; }),
      "Naturally wider ordinary vector changed");
  require(!wideReader.readRow(1, output) &&
      std::all_of(output.begin(), output.end(), [](float v) { return std::bit_cast<uint32_t>(v) == 0; }),
      "Naturally wider NULL vector changed");
  validateSplitRows(path);
  std::cout << "PASS full finite/NULL validation in bounded windows, 2 independent drivers, "
            << "selected sparse rows and unaligned 64KiB runs in original order, naturally wide rows, "
            << "normal validation cancellation and retry (checks=" << completeChecks << ")\n";
}
}  // namespace

int main(int argc, char** argv) {
  if (argc != 3) return 2;
  try {
    const auto mode = std::string_view(argv[1]);
    const auto begin = std::chrono::steady_clock::now();
    if (mode == "create") create(argv[2]);
    else if (mode == "eager") eager(argv[2]);
    else if (mode == "bounded") bounded(argv[2]);
    else return 2;
    rusage usage{};
    require(::getrusage(RUSAGE_SELF, &usage) == 0, "Cannot observe actual local memory");
    std::cout << mode << " peak RSS KiB=" << usage.ru_maxrss
              << ", elapsed us=" << std::chrono::duration_cast<std::chrono::microseconds>(
                  std::chrono::steady_clock::now() - begin).count() << '\n';
    return 0;
  } catch (const std::exception& failure) {
    std::cerr << failure.what() << '\n';
    return 1;
  }
}
