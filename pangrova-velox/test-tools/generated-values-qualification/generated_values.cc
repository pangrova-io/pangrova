// Actual local immutable generated values, no model or provider substitute.
#include "capabilities/artifact/GeneratedValueSegment.h"
#include "capabilities/artifact/RowLocatorSidecar.h"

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
#include <openssl/evp.h>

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
GeneratedValueInputWitness input(std::string_view bytes) {
  GeneratedValueInputWitness result;
  result.present = 1;
  unsigned int size = 0;
  require(EVP_Digest(bytes.data(), bytes.size(), result.sha256.data(), &size,
      EVP_sha256(), nullptr) == 1 && size == result.sha256.size(), "Cannot compute exact input hash");
  return result;
}

template <typename Function>
void rejects(Function&& test, const char* error) {
  bool rejected = false;
  try {
    test();
  } catch (const std::exception&) {
    rejected = true;
  }
  require(rejected, error);
}

void inputWitness(const std::string& path) {
  // Source rows interleave ordinary UTF-8, absent input and present empty bytes.
  const auto observed = std::array{input(std::string_view("a\0b", 3)), GeneratedValueInputWitness{}, input("")};
  const std::array<float, 6> values{1.0F, -2.0F, 0.0F, 0.0F, 3.0F, 4.0F};
  const std::array<uint8_t, 3> validity{1, 0, 1};
  GeneratedValueSegment::writeWithInputWitnesses(path, values, validity, 3, 2, observed);
  const auto length = std::filesystem::file_size(path);
  require(length == 32 + 1 + 24 + 3 * 33, "Witness segment did not use exact canonical layout");
  constexpr auto version = GeneratedValueSegment::kInputWitnessSchemaVersion;
  GeneratedValueSegmentReader reader(path, 3, 2, length, version);
  reader.validateAll();
  std::array<float, 2> found{};
  require(reader.readRow(2, found) && found[0] == 3.0F && found[1] == 4.0F,
      "Original selected vector changed");
  for (size_t i : {2U, 0U, 1U}) {
    require(reader.readInputWitness(i) == observed[i], "Original input row witness changed");
  }
  rejects([&] { reader.readInputWitness(3); }, "Out-of-range witness was admitted");
  const auto locatorPath = path + ".locators";
  using pangrova::artifact::GeneratedValueRowWitness;
  using pangrova::artifact::RowLocatorSidecar;
  std::array<uint64_t, 3> positions{7, 2, 19};
  RowLocatorSidecar::writePhysicalRowPositions(locatorPath, positions);
  std::array<GeneratedValueRowWitness, 3> roster{};
  reader.readInputRoster(locatorPath, roster, [] {});
  for (size_t i = 0; i < roster.size(); ++i) {
    require(roster[i].physical_row_position == positions[i] && roster[i].input == observed[i] &&
        roster[i].output_present == (validity[i] != 0), "Exact input/output/locator attestation differs");
  }
  auto accepted = roster;
  rejects([&] { reader.readInputRoster(locatorPath, std::span(roster).first(2), [] {}); },
      "Incomplete roster was admitted");
  rejects([&] { reader.readInputRoster(locatorPath, roster, {}); }, "Unfenced roster was admitted");
  positions[2] = positions[0];
  RowLocatorSidecar::writePhysicalRowPositions(locatorPath, positions);
  rejects([&] { reader.readInputRoster(locatorPath, roster, [] {}); }, "Duplicate locator was admitted");
  require(roster == accepted, "Partial failed roster escaped");
  positions[2] = UINT64_MAX;
  RowLocatorSidecar::writePhysicalRowPositions(locatorPath, positions);
  rejects([&] { reader.readInputRoster(locatorPath, roster, [] {}); }, "Overflowing locator was admitted");
  positions[2] = 19;
  RowLocatorSidecar::writePhysicalRowPositions(locatorPath, positions);
  size_t stopped = 0;
  rejects([&] { reader.readInputRoster(locatorPath, roster, [&] {
    if (++stopped == 5) throw std::runtime_error("cancel");
  }); }, "Roster ignored cancellation");
  require(roster == accepted, "Partial cancelled roster escaped");
  std::filesystem::resize_file(locatorPath, std::filesystem::file_size(locatorPath) - 1);
  rejects([&] { reader.readInputRoster(locatorPath, roster, [] {}); }, "Truncated locator was admitted");
  std::filesystem::remove(locatorPath);

  rejects([&] { GeneratedValueSegmentReader old(path, 3, 2, length); },
      "Old format identity admitted a new witness file");
  rejects([&] { GeneratedValueSegmentReader wrong(path, 3, 2, length, 4); },
      "Unknown witness format was admitted");
  rejects([&] { GeneratedValueSegmentReader limited(path, 3, 2, length - 1, version); },
      "Witness beyond byte grant was admitted");
  const auto historical = path + ".v2";
  GeneratedValueSegment::write(historical, values, validity, 3, 2);
  GeneratedValueSegmentReader old(historical, 3, 2, std::filesystem::file_size(historical));
  old.validateAll();
  rejects([&] { old.readInputWitness(0); }, "Historical v2 was upgraded to source evidence");
  rejects([&] { GeneratedValueSegmentReader wrong(historical, 3, 2, length, version); },
      "New witness identity admitted an old file");
  auto invalid = observed;
  invalid[0].present = 0;
  rejects([&] { GeneratedValueSegment::writeWithInputWitnesses(
      path + ".bad", values, validity, 3, 2, invalid); }, "NULL input with present model value was admitted");
  rejects([&] { GeneratedValueSegment::writeWithInputWitnesses(
      path + ".bad", values, validity, 3, 2, std::span(observed).first(2)); }, "Missing input row was admitted");
  const auto malformed = path + ".bad";
  std::filesystem::copy_file(path, malformed, std::filesystem::copy_options::overwrite_existing);
  {
    std::fstream out(malformed, std::ios::in | std::ios::out | std::ios::binary);
    out.seekp(57 + 33 + 1);
    out.put(1); // NULL input witness must have no digest bytes.
  }
  rejects([&] {
    GeneratedValueSegmentReader corrupt(malformed, 3, 2, length, version);
    corrupt.validateAll();
  }, "Malformed NULL input witness was admitted by full validation");
  rejects([&] {
    GeneratedValueSegmentReader corrupt(malformed, 3, 2, length, version);
    corrupt.readInputWitness(1);
  }, "Malformed NULL input witness was admitted by selected read");
  std::filesystem::resize_file(malformed, length - 1);
  rejects([&] { GeneratedValueSegmentReader truncated(malformed, 3, 2, length, version); },
      "Truncated witness was admitted");
  const auto many = path + ".many";
  constexpr uint64_t rows = 65537;
  std::vector<float> many_values(rows);
  std::vector<uint8_t> many_valid(rows);
  std::vector<GeneratedValueInputWitness> many_witnesses(rows);
  for (size_t i = 0; i < rows; ++i) {
    many_valid[i] = (i % 3 != 1);
    many_values[i] = many_valid[i] ? 1.0F : 0.0F;
    many_witnesses[i] = observed[i % 3];
  }
  GeneratedValueSegment::writeWithInputWitnesses(many, many_values, many_valid, rows, 1, many_witnesses);
  const auto manySize = std::filesystem::file_size(many);
  {
    GeneratedValueSegmentReader reopened(many, rows, 1, manySize, version);
    size_t cancellation = 0;
    rejects([&] { reopened.validateAll([&] {
      if (++cancellation == 20) throw std::runtime_error("cancel");
    }); }, "Witness scan ignored cancellation");
    reopened.validateAll();
    std::array<pangrova::artifact::GeneratedValueRowWitness, 1> rejected{};
    rejects([&] { reopened.readInputRoster(locatorPath, rejected, [] {}); },
        "Unbounded roster was admitted");
    for (size_t i : {0U, 1023U, 1024U, 65535U, 65536U}) {
      require(reopened.readInputWitness(i) == many_witnesses[i], "Witness window boundary differs");
    }
  }
  {
    const auto payload_end = 32 + (rows + 7) / 8 + rows * sizeof(float);
    std::fstream out(many, std::ios::in | std::ios::out | std::ios::binary);
    out.seekp(payload_end + 65536 * 33); // Final validity window, invalid witness tag.
    out.put(2);
  }
  rejects([&] {
    GeneratedValueSegmentReader reopened(many, rows, 1, manySize, version);
    reopened.validateAll();
  }, "Bad final witness window was not validated");
  std::filesystem::remove(many);
  std::cout << "PASS exact input digest witness order, legacy isolation and malformed negative cases\n";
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
    else if (mode == "witness") inputWitness(argv[2]);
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
