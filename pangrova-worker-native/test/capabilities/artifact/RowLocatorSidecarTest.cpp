// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include <gtest/gtest.h>

#include <filesystem>
#include <string>
#include <vector>

#include "TestTempDirectory.h"
#include "capabilities/artifact/RowLocatorSidecar.h"

namespace pangrova::artifact::test {
namespace {

TEST(RowLocatorSidecarTest, RoundTripsUnsignedPhysicalPositions) {
  pangrova::test::TestTempDirectory directory;
  const auto file = (directory.path() / "locators").string();
  const std::vector<uint64_t> positions{0, 7, 4'294'967'297ULL};
  RowLocatorSidecar::writePhysicalRowPositions(file, positions);

  EXPECT_EQ(
      RowLocatorSidecar::readPhysicalRowPositions(file, 3),
      positions);
}

TEST(RowLocatorSidecarTest, RejectsConfiguredEntryBound) {
  pangrova::test::TestTempDirectory directory;
  const auto file = (directory.path() / "locators").string();
  const std::vector<uint64_t> positions{0, 1, 2};
  RowLocatorSidecar::writePhysicalRowPositions(file, positions);

  EXPECT_THROW(
      RowLocatorSidecar::readPhysicalRowPositions(file, 2),
      std::runtime_error);
}

TEST(RowLocatorSidecarTest, RejectsTrailingOrTruncatedBytes) {
  pangrova::test::TestTempDirectory directory;
  const auto file = (directory.path() / "locators").string();
  const std::vector<uint64_t> positions{0, 1};
  RowLocatorSidecar::writePhysicalRowPositions(file, positions);
  std::filesystem::resize_file(
      file, std::filesystem::file_size(file) - 1);

  EXPECT_THROW(
      RowLocatorSidecar::readPhysicalRowPositions(file, 2),
      std::runtime_error);
}

}  // namespace
}  // namespace pangrova::artifact::test
