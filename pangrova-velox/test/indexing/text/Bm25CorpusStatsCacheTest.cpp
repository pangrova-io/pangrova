// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include <gtest/gtest.h>

#include <filesystem>
#include <future>
#include <memory>
#include <string>
#include <vector>

#include "TestTempDirectory.h"
#include "engine/resource/artifact/cache/ParsedArtifactCache.h"
#include "indexing/text/bm25/Bm25CorpusStatsCache.h"

namespace pangrova::text::bm25::test {
namespace {

class Bm25CorpusStatsCacheTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (resource::ParsedArtifactCache::instance().enabled()) {
      resource::ParsedArtifactCache::instance().shutdown();
    }
  }

  void TearDown() override {
    if (resource::ParsedArtifactCache::instance().enabled()) {
      resource::ParsedArtifactCache::instance().shutdown();
    }
  }
};

TEST_F(Bm25CorpusStatsCacheTest, ExactSizingRespectsAdmissionAndRetiredLease) {
  pangrova::test::TestTempDirectory directory;
  const auto first = (directory.path() / "first.stats").string();
  const auto second = (directory.path() / "second.stats").string();
  const auto long_term = std::string("alpha") + std::string(256 * 1024, 'a');
  Bm25CorpusStats::writeShard(first, 1, 2, {{long_term, 1}, {"beta", 1}});
  std::filesystem::copy_file(first, second);
  const uint64_t resident = Bm25CorpusStats::residentBytesFromDisk(first);
  auto& cache = Bm25CorpusStatsCache::instance();
  auto& parsed = resource::ParsedArtifactCache::instance();
  parsed.configure(resident - 1);
  EXPECT_EQ(cache.getOrLoad(first), nullptr);
  EXPECT_EQ(parsed.usedBytes(), 0);
  EXPECT_EQ(parsed.reservedBytes(), 0);

  parsed.configure(resident);
  auto lease = cache.getOrLoad(first);
  ASSERT_NE(lease, nullptr);
  EXPECT_EQ(lease->residentBytes(), resident);
  EXPECT_EQ(lease->documentFrequency(long_term), 1);
  EXPECT_EQ(parsed.usedBytes(), resident);
  cache.evict(first);
  EXPECT_EQ(parsed.size(), 0);
  EXPECT_EQ(parsed.usedBytes(), resident);
  EXPECT_EQ(cache.getOrLoad(second), nullptr);
  EXPECT_EQ(parsed.reservedBytes(), 0);
  EXPECT_EQ(lease->documentFrequency("beta"), 1);
  lease.reset();
  EXPECT_EQ(parsed.usedBytes(), 0);

  std::vector<std::future<std::shared_ptr<Bm25CorpusStats>>> requests;
  for (size_t index = 0; index < 8; ++index) {
    requests.push_back(std::async(std::launch::async, [&] { return cache.getOrLoad(second); }));
  }
  std::vector<std::shared_ptr<Bm25CorpusStats>> admitted;
  for (auto& request : requests) admitted.push_back(request.get());
  ASSERT_NE(admitted.front(), nullptr);
  for (const auto& loaded : admitted) EXPECT_EQ(loaded, admitted.front());
  EXPECT_EQ(parsed.usedBytes(), resident);
  EXPECT_EQ(parsed.reservedBytes(), 0);
  EXPECT_EQ(parsed.size(), 1);
  admitted.clear();
  cache.evict(second);
  EXPECT_EQ(parsed.usedBytes(), 0);
}

}  // namespace
}  // namespace pangrova::text::bm25::test
