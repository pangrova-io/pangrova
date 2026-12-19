// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include <gtest/gtest.h>

#include <bit>
#include <filesystem>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "TestTempDirectory.h"
#include "engine/resource/SelectedVectorBatchRead.h"
#include "capabilities/artifact/GeneratedValueSegment.h"
#include "engine/velox/plan/ArtifactInputMemory.h"

namespace pangrova::resource::test {
namespace {

constexpr size_t kRows = 8192;
constexpr uint32_t kDimension = 4;

struct Source {
  std::string name;
  std::string path;
  std::vector<float> values;
  std::vector<uint8_t> validity;
};

void verify(const std::vector<Source>& sources, const std::vector<std::pair<size_t, uint64_t>>& selected,
    size_t maximumOpens, bool shouldOrder) {
  std::vector<float> output(selected.size() * kDimension);
  std::vector<uint8_t> validity(selected.size(), 2);
  std::unique_ptr<SelectedFloatVectorReader> reader;
  size_t opened = sources.size();
  size_t opens = 0, checkpoints = 0;
  const uint64_t scratchBytes = selected.size() * sizeof(size_t) + 64 * 1024;
  pangrova::velox::ArtifactInputMemory owner(standaloneHeapResource(), scratchBytes);
  SelectedVectorBatchRead::read(selected.size(), kDimension, output,
      [&](size_t row) {
        const auto& [source, ordinal] = selected[row];
        return SelectedVectorReadKey{sources[source].name, ordinal};
      },
      [&](size_t row) -> SelectedFloatVectorReader& {
        const auto source = selected[row].first;
        if (source != opened) {
          const auto& item = sources[source];
          reader = std::make_unique<artifact::GeneratedValueSegmentReader>(
              item.path, kRows, kDimension, std::filesystem::file_size(item.path));
          opened = source;
          ++opens;
        }
        return *reader;
      },
      [&](size_t row, bool valid) {
        EXPECT_EQ(validity[row], 2);
        validity[row] = valid;
      }, owner, [&] { ++checkpoints; });
  EXPECT_LE(opens, maximumOpens);
  EXPECT_GT(checkpoints, selected.size());
  EXPECT_EQ(owner.liveBytes(), 0);
  if (!shouldOrder) {
    EXPECT_EQ(owner.peakBytes(), 0);
  } else {
    EXPECT_LE(owner.peakBytes(), scratchBytes);
    EXPECT_GT(owner.peakBytes(), 0);
  }
  for (size_t row = 0; row < selected.size(); ++row) {
    const auto& [source, ordinal] = selected[row];
    const auto& item = sources[source];
    EXPECT_EQ(validity[row], item.validity[ordinal]);
    for (size_t element = 0; element < kDimension; ++element) {
      EXPECT_EQ(std::bit_cast<uint32_t>(output[row * kDimension + element]),
          std::bit_cast<uint32_t>(item.values[ordinal * kDimension + element]));
    }
  }
}

TEST(SelectedVectorBatchReadTest, CoalescesImmutableSourcesAndRestoresOriginalOrder) {
  pangrova::test::TestTempDirectory directory;
  std::vector<Source> sources;
  for (size_t source = 0; source < 3; ++source) {
    auto& item = sources.emplace_back();
    item.name = "source-" + std::to_string(source);
    item.path = (directory.path() / item.name).string();
    item.values.resize(kRows * kDimension);
    item.validity.resize(kRows);
    for (size_t row = 0; row < kRows; ++row) {
      item.validity[row] = (row + source) % 11 != 0;
      if (item.validity[row]) {
        for (size_t element = 0; element < kDimension; ++element) {
          item.values[row * kDimension + element] =
              static_cast<float>(source * kRows + row) + static_cast<float>(element) / 16;
        }
      }
    }
    artifact::GeneratedValueSegment::write(item.path, item.values, item.validity, kRows, kDimension);
    artifact::GeneratedValueSegmentReader reader(item.path, kRows, kDimension, std::filesystem::file_size(item.path));
    reader.validateAll();
  }
  std::vector<std::pair<size_t, uint64_t>> ordered;
  for (uint64_t ordinal = 137; ordinal < 4233; ++ordinal) ordered.emplace_back(0, ordinal);
  verify(sources, ordered, 1, false);

  std::vector<std::pair<size_t, uint64_t>> interleaved;
  for (uint64_t ordinal = 4096; ordinal > 0; --ordinal) {
    for (size_t source = 0; source < sources.size(); ++source) {
      interleaved.emplace_back(source, ordinal);
    }
  }
  verify(sources, interleaved, 16, true);

  // A few long contiguous runs are intentionally left in their original
  // order instead of allocating and sorting a permutation unnecessarily.
  std::vector<std::pair<size_t, uint64_t>> mixed;
  for (uint64_t block = 0; block < 4; ++block) {
    for (size_t source = 0; source < sources.size(); ++source) {
      for (uint64_t offset = 0; offset < 256; ++offset) {
        mixed.emplace_back((source + block) % sources.size(), block * 1024 + offset + 1);
      }
    }
  }
  verify(sources, mixed, 12, false);
}

}  // namespace
}  // namespace pangrova::resource::test
