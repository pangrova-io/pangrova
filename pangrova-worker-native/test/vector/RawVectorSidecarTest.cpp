// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <stdexcept>
#include <streambuf>
#include <vector>

#include "TestTempDirectory.h"
#include "vector/ann/BinaryIndexIo.h"
#include "vector/ann/RawVectorSidecar.h"

namespace pangrova::vector::ann::test {
namespace {

std::vector<float> values(size_t count) {
  std::vector<float> result(count);
  const std::array<uint32_t, 8> bits{
      0U, 0x80000000U, 1U, 0x80000001U, 0x7f7fffffU, 0xff7fffffU, 0x7fc00001U, 0x3f800000U};
  for (size_t i = 0; i < count; ++i) result[i] = std::bit_cast<float>(bits[i % bits.size()]);
  return result;
}

std::vector<char> littleEndianOracle(std::span<const float> source) {
  std::vector<char> result;
  result.reserve(source.size() * sizeof(float));
  for (float value : source) {
    const auto bits = std::bit_cast<uint32_t>(value);
    for (size_t byte = 0; byte < sizeof(float); ++byte) {
      result.push_back(static_cast<char>((bits >> (byte * 8)) & 0xffU));
    }
  }
  return result;
}

std::vector<char> readBytes(const std::filesystem::path& path) {
  std::ifstream input(path, std::ios::binary);
  return {std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
}

TEST(RawVectorSidecarTest, PreservesHeaderlessFloatBitsAtEveryChunkBoundary) {
  pangrova::test::TestTempDirectory directory;
  const auto path = directory.path() / "vectors.bin";
  for (size_t count : {0U, 1U, 16383U, 16384U, 16385U, 32768U, 65537U}) {
    auto source = values(count);
    size_t checkpoints = 0;
    writeRawVectorSidecar(path.string(), source, [&] { ++checkpoints; });
    EXPECT_EQ(std::filesystem::file_size(path), source.size() * sizeof(float));
    EXPECT_EQ(readBytes(path), littleEndianOracle(source));
    EXPECT_EQ(checkpoints, (count + 16383) / 16384 + 3);
  }
}

TEST(RawVectorSidecarTest, CancellationNeverReturnsSuccessfulClosure) {
  pangrova::test::TestTempDirectory directory;
  auto source = values(32768);
  const auto before = directory.path() / "before.bin";
  EXPECT_THROW(writeRawVectorSidecar(before.string(), source, [] {
    throw std::runtime_error("revoked");
  }), std::runtime_error);
  EXPECT_FALSE(std::filesystem::exists(before));

  const auto partial = directory.path() / "partial.bin";
  size_t checks = 0;
  EXPECT_THROW(writeRawVectorSidecar(partial.string(), source, [&] {
    if (++checks == 3) throw std::runtime_error("revoked");
  }), std::runtime_error);
  EXPECT_EQ(checks, 3);
  EXPECT_LE(std::filesystem::file_size(partial), 64 * 1024);

  const auto complete_but_revoked = directory.path() / "after-close.bin";
  checks = 0;
  EXPECT_THROW(writeRawVectorSidecar(complete_but_revoked.string(), source, [&] {
    if (++checks == 5) throw std::runtime_error("revoked");
  }), std::runtime_error);
  EXPECT_EQ(std::filesystem::file_size(complete_but_revoked), source.size() * sizeof(float));
  EXPECT_THROW(writeRawVectorSidecar(directory.path().string(), source), std::runtime_error);
}

class RecordingBuffer final : public std::streambuf {
 public:
  explicit RecordingBuffer(size_t fail_after = 0) : fail_after_(fail_after) {}
  size_t writes{0};
  size_t largest{0};
  size_t total{0};

 private:
  std::streamsize xsputn(const char*, std::streamsize count) override {
    ++writes;
    largest = std::max(largest, static_cast<size_t>(count));
    if (fail_after_ != 0 && writes == fail_after_) return count - 1;
    total += static_cast<size_t>(count);
    return count;
  }
  size_t fail_after_;
};

TEST(RawVectorSidecarTest, CanonicalWriterChecksEveryBoundedChunkAndStopsOnShortWrite) {
  auto source = values(65537);
  RecordingBuffer complete;
  std::ostream output(&complete);
  size_t checks = 0;
  EXPECT_TRUE(writeLittleEndianArray<float>(output, source, [&] { ++checks; }));
  EXPECT_EQ(checks, complete.writes);
  EXPECT_EQ(complete.total, source.size() * sizeof(float));
  EXPECT_LE(complete.largest, 64 * 1024);

  RecordingBuffer failed(2);
  std::ostream broken(&failed);
  checks = 0;
  EXPECT_FALSE(writeLittleEndianArray<float>(broken, source, [&] { ++checks; }));
  EXPECT_EQ(checks, 2);
  EXPECT_EQ(failed.writes, 2);
  EXPECT_LE(failed.largest, 64 * 1024);
}

}  // namespace
}  // namespace pangrova::vector::ann::test
