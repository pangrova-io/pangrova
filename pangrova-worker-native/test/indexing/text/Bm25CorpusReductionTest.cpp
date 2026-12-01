// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include <gtest/gtest.h>

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <new>
#include <stdexcept>
#include <string>
#include <vector>

#include "TestTempDirectory.h"
#include "engine/resource/OwnerMemoryResource.h"
#include "indexing/text/bm25/Bm25CorpusStats.h"
#include "indexing/text/bm25/Bm25Segment.h"

namespace pangrova::text::bm25::test {
namespace {

class ReductionOwner final : public resource::OwnerMemoryResource {
 public:
  explicit ReductionOwner(size_t limit = std::numeric_limits<size_t>::max()) : limit_(limit) {}
  size_t live() const { return live_; }
  size_t peak() const { return peak_; }

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    if (bytes > limit_ - live_) throw std::bad_alloc();
    auto* allocated = resource::standaloneHeapResource().allocate(bytes, alignment);
    live_ += bytes;
    peak_ = std::max(peak_, live_);
    return allocated;
  }

  void do_deallocate(void* pointer, size_t bytes, size_t alignment) override {
    resource::standaloneHeapResource().deallocate(pointer, bytes, alignment);
    live_ -= bytes;
  }

  bool do_is_equal(const resource::OwnerMemoryResource& other) const noexcept override {
    return this == &other;
  }

  size_t limit_;
  size_t live_{0};
  size_t peak_{0};
};

std::vector<char> fileBytes(const std::string& path) {
  std::ifstream input(path, std::ios::binary);
  return {std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
}

TEST(Bm25CorpusReductionTest, RetainedAndNewShardsExactlyMatchFreshCorpusWithinGrant) {
  pangrova::test::TestTempDirectory directory;
  auto file = [&](const std::string& name) { return (directory.path() / name).string(); };
  Bm25SegmentBuilder retained, removed, added, fresh;
  for (const auto& text : {"alpha alpha beta", "beta", ""}) {
    retained.addDocument(text);
    fresh.addDocument(text);
  }
  removed.addDocument("absent removed removed");
  for (const auto& text : {"alpha gamma", ""}) {
    added.addDocument(text);
    fresh.addDocument(text);
  }
  retained.writeStatistics(file("retained"));
  removed.writeStatistics(file("removed"));
  added.writeStatistics(file("added"));
  fresh.writeStatistics(file("fresh"));
  Bm25CorpusStats::mergeSortedShards({file("retained"), file("removed")}, file("old"));
  const auto old = fileBytes(file("old"));
  const uint64_t grant = std::filesystem::file_size(file("fresh"));
  ReductionOwner owner;
  size_t checkpoints = 0;
  Bm25CorpusStats::mergeSortedShards({file("retained"), file("added")}, file("new"), owner,
      grant, [&] { ++checkpoints; });
  EXPECT_EQ(owner.live(), 0);
  EXPECT_GT(owner.peak(), 0);
  EXPECT_EQ(fileBytes(file("new")), fileBytes(file("fresh")));
  EXPECT_EQ(fileBytes(file("old")), old);
  auto statistics = Bm25CorpusStats::load(file("new"), std::numeric_limits<uint64_t>::max());
  EXPECT_EQ(statistics.documentCount(), 5);
  EXPECT_EQ(statistics.totalDocumentLength(), 6);
  EXPECT_EQ(statistics.documentFrequency("alpha"), 2);
  EXPECT_EQ(statistics.documentFrequency("beta"), 2);
  EXPECT_EQ(statistics.documentFrequency("removed"), 0);
  EXPECT_EQ(statistics.documentFrequency("gamma"), 1);

  EXPECT_THROW(Bm25CorpusStats::mergeSortedShards(
      {file("added"), file("retained")}, file("denied"), owner, grant - 1, [] {}),
      std::runtime_error);
  EXPECT_LE(std::filesystem::file_size(file("denied")), grant - 1);
  EXPECT_EQ(owner.live(), 0);
  size_t calls = 0;
  EXPECT_THROW(Bm25CorpusStats::mergeSortedShards(
      {file("retained"), file("added")}, file("cancelled"), owner, grant, [&] {
        if (++calls == checkpoints - 1) throw std::runtime_error("cancelled");
      }), std::runtime_error);
  EXPECT_EQ(owner.live(), 0);
  ReductionOwner bounded(100);
  EXPECT_THROW(Bm25CorpusStats::mergeSortedShards(
      {file("retained"), file("added")}, file("memory-denied"), bounded, grant, [] {}),
      std::bad_alloc);
  EXPECT_EQ(bounded.live(), 0);
}

TEST(Bm25CorpusReductionTest, StreamsSparseIndexesAndRetainsNoVocabularySizedAllocation) {
  pangrova::test::TestTempDirectory directory;
  const auto first = (directory.path() / "first").string();
  const auto second = (directory.path() / "second").string();
  const auto output = (directory.path() / "output").string();
  size_t smallPeak = 0;
  for (size_t count : {size_t{1024}, size_t{16384}}) {
    std::vector<std::pair<std::string, uint64_t>> terms;
    terms.reserve(count);
    for (size_t ordinal = 0; ordinal < count; ++ordinal) {
      auto suffix = std::to_string(ordinal);
      terms.emplace_back(std::string(128, 'a') + std::string(8 - suffix.size(), '0') + suffix, 1);
    }
    Bm25CorpusStats::writeShard(first, 1, count, terms);
    Bm25CorpusStats::writeShard(second, 1, count, terms);
    ReductionOwner owner;
    Bm25CorpusStats::mergeSortedShards({first, second}, output, owner,
        std::numeric_limits<uint64_t>::max(), [] {});
    EXPECT_EQ(owner.live(), 0);
    if (smallPeak == 0) smallPeak = owner.peak();
    EXPECT_EQ(owner.peak(), smallPeak);
    auto result = Bm25CorpusStats::load(output, std::numeric_limits<uint64_t>::max());
    EXPECT_EQ(result.documentCount(), 2);
    EXPECT_EQ(result.totalDocumentLength(), 2 * count);
    for (const auto& [term, _] : terms) EXPECT_EQ(result.documentFrequency(term), 2);
  }
  // Normal truncated immutable receipt is rejected without retaining buffers.
  std::filesystem::resize_file(first, std::filesystem::file_size(first) - 1);
  ReductionOwner owner;
  EXPECT_THROW(Bm25CorpusStats::mergeSortedShards({first, second}, output, owner,
      std::numeric_limits<uint64_t>::max(), [] {}), std::runtime_error);
  EXPECT_EQ(owner.live(), 0);
}

TEST(Bm25CorpusReductionTest, ZeroLengthDocumentsRemainDistinctFromNoShard) {
  pangrova::test::TestTempDirectory directory;
  const auto first = (directory.path() / "first").string();
  const auto second = (directory.path() / "second").string();
  const auto output = (directory.path() / "output").string();
  Bm25CorpusStats::writeShard(first, 5, 0, {});
  Bm25CorpusStats::writeShard(second, 7, 0, {});
  ReductionOwner owner;
  Bm25CorpusStats::mergeSortedShards({first, second}, output, owner, 64, [] {});
  auto result = Bm25CorpusStats::load(output, 1024);
  EXPECT_EQ(std::filesystem::file_size(output), 64);
  EXPECT_EQ(result.documentCount(), 12);
  EXPECT_EQ(result.totalDocumentLength(), 0);
  EXPECT_EQ(result.documentFrequency("missing"), 0);
  EXPECT_EQ(owner.live(), 0);
  EXPECT_THROW(Bm25CorpusStats::mergeSortedShards({}, output, owner, 64, [] {}),
      std::invalid_argument);
}

}  // namespace
}  // namespace pangrova::text::bm25::test
