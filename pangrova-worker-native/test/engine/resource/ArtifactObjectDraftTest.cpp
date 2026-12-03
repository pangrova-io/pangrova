// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "engine/resource/ArtifactObjectDraft.h"

#include <gtest/gtest.h>

#include <array>
#include <sstream>
#include <string>
#include <string_view>

namespace pangrova::resource {
namespace {

TEST(ArtifactObjectDraftTest, SharesOriginalContentAddressAcrossScopedProviders) {
  const std::string bytes("ordinary artifact bytes\0\xff\x10", 26);
  constexpr std::string_view suffix =
      "/TABULAR_DATA-530641882b171936bacd6216f600d0a813845f9d818c7e4759bf13fef5bc3adb.bin";
  for (const auto provider : {ArtifactObjectProvider::S3, ArtifactObjectProvider::OSS}) {
    const auto root = (provider == ArtifactObjectProvider::S3 ? std::string("s3://warehouse") :
        std::string("oss://warehouse")) + "/generation/attempt-original/chunk-0";
    std::istringstream source(bytes);
    std::array<char, 4> window{};
    const auto draft = ArtifactObjectDraft::inspect(source, root, "TABULAR_DATA", window);
    EXPECT_EQ(draft.uri(), root + std::string(suffix));
    EXPECT_EQ(draft.content().size, bytes.size());
    ArtifactObjectRevision original(provider, draft.uri(), "original-version",
        bytes.size(), draft.content().sha256);
    EXPECT_TRUE(draft.matches(original));
    rewindFileContent(source);
    std::string observed;
    copyExactFileContent(source, draft.content(), window, [&](std::string_view part) {
      EXPECT_LE(part.size(), window.size());
      observed.append(part);
    });
    EXPECT_EQ(observed, bytes);
  }
}

TEST(ArtifactObjectDraftTest, PreservesLocalAndTrailingSlashContentAddress) {
  std::istringstream a("abc"), b("abc");
  std::array<char, 2> window{};
  const auto first = ArtifactObjectDraft::inspect(a, "/warehouse/generation", "ROW_LOCATORS", window);
  const auto second = ArtifactObjectDraft::inspect(b, "/warehouse/generation/", "ROW_LOCATORS", window);
  EXPECT_EQ(first.uri(), second.uri());
  EXPECT_EQ(first.uri(),
      "/warehouse/generation/ROW_LOCATORS-ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad.bin");
  EXPECT_EQ(first.content(), second.content());
}

}  // namespace
}  // namespace pangrova::resource
