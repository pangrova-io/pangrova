// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include <gtest/gtest.h>

#include <unistd.h>
#include <stdexcept>

#include <boost/multiprecision/cpp_bin_float.hpp>

#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <memory>
#include <numeric>
#include <random>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "engine/velox/plan/ArtifactInputMemory.h"
#include "indexing/text/bm25/Bm25Analyzer.h"
#include "indexing/text/bm25/Bm25CorpusStats.h"
#include "indexing/text/bm25/Bm25Scoring.h"
#include "indexing/text/bm25/Bm25Segment.h"

namespace pangrova::text::bm25::test {
namespace {

class TestFile final {
 public:
  TestFile() {
    // CTest executes one case per process concurrently. A clock value is not
    // a filesystem reservation; another owner could truncate/remove our file.
    auto pattern = (std::filesystem::temp_directory_path() / "pangrova-bm25-XXXXXX").string();
    std::vector<char> name(pattern.begin(), pattern.end());
    name.push_back('\0');
    const int descriptor = ::mkstemp(name.data());
    if (descriptor < 0) throw std::runtime_error("Cannot reserve BM25 test file");
    path_ = name.data();
    if (::close(descriptor) != 0) {
      std::error_code ignored;
      std::filesystem::remove(path_, ignored);
      throw std::runtime_error("Cannot close reserved BM25 test file");
    }
  }
  ~TestFile() {
    std::error_code ignored;
    std::filesystem::remove(path_, ignored);
  }
  std::string path() const { return path_.string(); }

 private:
  std::filesystem::path path_;
};

TEST(Bm25AnalyzerTest, ProducesDeterministicLatinAndCjkTokens) {
  EXPECT_EQ(
      Bm25Analyzer::tokenize("Hello, HELLO 世界"),
      (std::vector<std::string>{"hello", "hello", "世", "界"}));
  EXPECT_THROW(
      Bm25Analyzer::tokenize(std::string("\xC0\xAF", 2)),
      std::invalid_argument);
  EXPECT_THROW(
      Bm25Analyzer::tokenize("value", "unknown"),
      std::invalid_argument);
}

TEST(Bm25AnalyzerTest, VisitorMatchesMaterializedTokensInSourceOrder) {
  const std::vector<std::string> samples{
      "", "Hello, HELLO 世界", "Ångström 東京 한글 𝄞 🙂",
      "123 -- abCD 。、！ ＡＢＣ", "CJK世界mixed日本語",
      std::string(128, 'A') + " " + std::string(128, 'B') + " "};
  for (const auto& text : samples) {
    std::vector<std::string> visited;
    Bm25Analyzer::visitTokens(text, [&](std::string_view token) {
      visited.emplace_back(token);
    });
    EXPECT_EQ(visited, Bm25Analyzer::tokenize(text));
    std::vector<std::string> owned;
    Bm25Analyzer::visitTokens(text, [&](std::string&& token) {
      owned.push_back(std::move(token));
    });
    EXPECT_EQ(owned, visited);
  }
  EXPECT_THROW(Bm25Analyzer::visitTokens("value", {}), std::invalid_argument);
  EXPECT_THROW(Bm25Analyzer::visitTokens("value", [](std::string_view) {}, "unknown"),
               std::invalid_argument);
  EXPECT_THROW(Bm25Analyzer::visitTokens(std::string("prefix \xC0\xAF", 9),
                                       [](std::string_view) {}), std::invalid_argument);
}

TEST(Bm25SegmentTest, RejectedDocumentDoesNotCommitEarlierEmittedTermsOrOrdinal) {
  Bm25SegmentBuilder builder;
  builder.addDocument("alpha beta");
  const auto bytes = builder.estimatedMemoryBytes();
  EXPECT_THROW(builder.addDocument(std::string("invalid prefix \xC0\xAF", 17)),
               std::invalid_argument);
  EXPECT_EQ(builder.documentCount(), 1);
  EXPECT_EQ(builder.estimatedMemoryBytes(), bytes);
  builder.addDocument("gamma gamma");
  Bm25SegmentBuilder reference;
  reference.addDocument("alpha beta");
  reference.addDocument("gamma gamma");
  EXPECT_EQ(builder.documentCount(), reference.documentCount());
  EXPECT_EQ(builder.estimatedMemoryBytes(), reference.estimatedMemoryBytes());
  TestFile actual_segment;
  TestFile reference_segment;
  TestFile actual_statistics;
  TestFile reference_statistics;
  builder.write(actual_segment.path());
  reference.write(reference_segment.path());
  builder.writeStatistics(actual_statistics.path());
  reference.writeStatistics(reference_statistics.path());
  auto read = [](const std::string& path) {
    std::ifstream input(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(input), {});
  };
  EXPECT_EQ(read(actual_segment.path()), read(reference_segment.path()));
  EXPECT_EQ(read(actual_statistics.path()), read(reference_statistics.path()));
}

TEST(Bm25SegmentTest, TaskOwnedBuilderStagesAndWritesExactSegmentAndStatistics) {
  TestFile segment_path, statistics_path, baseline_segment, baseline_statistics;
  constexpr size_t documents = 4096;
  constexpr uint64_t grant = 16 * 1024 * 1024;
  pangrova::velox::ArtifactInputMemory aggregate(resource::standaloneHeapResource(), grant);
  pangrova::velox::ArtifactInputMemory builder_owner(aggregate, grant);
  {
    resource::OwnerVector<uint64_t> locators(&aggregate);
    locators.reserve(documents);
    Bm25SegmentBuilder builder(builder_owner);
    Bm25SegmentBuilder baseline;
    size_t checkpoints = 0;
    const auto checkpoint = [&] { ++checkpoints; };
    for (size_t doc = 0; doc < documents; ++doc) {
      locators.push_back(doc * 2 + 1);
      std::string text;
      if (doc % 23 != 0) {
        text = "Alpha alpha pangrova 世界 ordinarylongnormalizedterm" +
            std::to_string(doc % 1024) + " topic" + std::to_string(doc % 521);
      }
      if (doc % 997 == 0) text += " " + std::string(8193, 'x');
      builder.addDocument(text, checkpoint);
      baseline.addDocument(text);
      // The same original conservative check excludes the builder's live
      // bytes, even though the aggregate owner now also charges them.
      EXPECT_LE(builder.estimatedMemoryBytes(), aggregate.availableBytes() + builder_owner.liveBytes());
    }
    EXPECT_EQ(builder.documentCount(), documents);
    EXPECT_EQ(builder.estimatedMemoryBytes(), baseline.estimatedMemoryBytes());
    const auto resident = builder_owner.liveBytes();
    EXPECT_GT(resident, 0);
    const auto before = checkpoints;
    builder.write(segment_path.path(), checkpoint);
    builder.writeStatistics(statistics_path.path(), checkpoint);
    EXPECT_GT(checkpoints, before);
    EXPECT_EQ(builder_owner.liveBytes(), resident);
    EXPECT_GT(builder_owner.peakBytes(), resident);
    EXPECT_LE(aggregate.peakBytes(), grant);
    baseline.write(baseline_segment.path());
    baseline.writeStatistics(baseline_statistics.path());
  }
  EXPECT_EQ(builder_owner.liveBytes(), 0);
  EXPECT_EQ(aggregate.liveBytes(), 0);
  const auto read = [](const std::string& path) {
    std::ifstream input(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(input), {});
  };
  EXPECT_EQ(read(segment_path.path()), read(baseline_segment.path()));
  EXPECT_EQ(read(statistics_path.path()), read(baseline_statistics.path()));
  auto segment = Bm25Segment::load(segment_path.path(), Bm25Segment::residentBytesFromDisk(segment_path.path()));
  auto statistics = Bm25CorpusStats::load(statistics_path.path(),
      Bm25CorpusStats::residentBytesFromDisk(statistics_path.path()));
  EXPECT_EQ(segment.documentCount(), documents);
  EXPECT_EQ(statistics.documentCount(), documents);
  const auto tokens = Bm25Analyzer::tokenize("alpha 世界 ordinarylongnormalizedterm17");
  const auto rank = segment.search(tokens, 32, 1.2, 0.75, statistics);
  EXPECT_EQ(rank.size(), 32);
}

TEST(Bm25SegmentTest, RepeatedTermsAndMultilingualDocumentsRetainExactFrequencies) {
  Bm25SegmentBuilder builder;
  std::string large;
  constexpr size_t repetitions = 100000;
  for (size_t i = 0; i < repetitions; ++i) large += "LONGDOCUMENTTERM0123456789 世界 ";
  builder.addDocument(large);
  builder.addDocument("longdocumentterm0123456789");
  builder.addDocument("unrelated");
  TestFile segment_file;
  TestFile stats_file;
  builder.write(segment_file.path());
  builder.writeStatistics(stats_file.path());
  auto segment = Bm25Segment::load(segment_file.path(),
      Bm25Segment::residentBytesFromDisk(segment_file.path()));
  auto corpus = Bm25CorpusStats::load(stats_file.path(),
      Bm25CorpusStats::residentBytesFromDisk(stats_file.path()));
  EXPECT_EQ(segment.documentCount(), 3);
  EXPECT_EQ(corpus.documentCount(), 3);
  EXPECT_EQ(corpus.totalDocumentLength(), repetitions * 3 + 2);
  auto hits = segment.search({"longdocumentterm0123456789", "世", "界"},
                             3, 1.2, 0.75, corpus);
  ASSERT_EQ(hits.size(), 2);
  EXPECT_EQ(hits.front().document, 0);
  EXPECT_EQ(hits.back().document, 1);
}

TEST(Bm25SegmentTest, RoundTripsAndRanksByCorpusStatistics) {
  Bm25SegmentBuilder builder;
  builder.addDocument("distributed native search search");
  builder.addDocument("distributed query engine");
  builder.addDocument("unrelated document");
  TestFile file;
  TestFile statistics_file;
  builder.write(file.path());
  builder.writeStatistics(statistics_file.path());

  const uint64_t resident = Bm25Segment::residentBytesFromDisk(file.path());
  auto segment = Bm25Segment::load(file.path(), resident);
  auto corpus_stats = Bm25CorpusStats::load(
      statistics_file.path(),
      Bm25CorpusStats::residentBytesFromDisk(statistics_file.path()));
  auto results = segment.search(
      Bm25Analyzer::tokenize("distributed search"), 2, 1.2, 0.75,
      corpus_stats);

  ASSERT_EQ(segment.documentCount(), 3);
  ASSERT_EQ(results.size(), 2);
  EXPECT_EQ(results[0].document, 0);
  EXPECT_EQ(results[1].document, 1);
  EXPECT_GT(results[0].score, results[1].score);
  EXPECT_EQ(segment.residentBytes(), resident);
}

TEST(Bm25SegmentTest, PreservesRareTermRankForLargeCorpusCounts) {
  // Corpus statistics are merged uint64 counts, not double approximations.
  // Both frequencies round to the same double; the missing document counts differ.
  constexpr uint64_t documents = uint64_t{1} << 55;
  TestFile segment_file, stats_file;
  Bm25SegmentBuilder builder;
  builder.addDocument("common");
  builder.addDocument("rarer");
  builder.write(segment_file.path());
  Bm25CorpusStats::writeShard(stats_file.path(), documents, 2 * documents,
      {{"common", documents - 1}, {"rarer", documents - 2}});
  const auto segment = Bm25Segment::load(segment_file.path(),
      Bm25Segment::residentBytesFromDisk(segment_file.path()));
  auto corpus = std::make_shared<Bm25CorpusStats>(Bm25CorpusStats::load(
      stats_file.path(), Bm25CorpusStats::residentBytesFromDisk(stats_file.path())));
  const std::vector<std::string> terms{"common", "rarer"};
  const std::array<uint64_t, 2> positions{0, 1};
  const auto check = [&](const auto& hits) {
    ASSERT_EQ(hits.size(), 2);
    EXPECT_EQ(hits[0].document, 1);
    EXPECT_EQ(hits[1].document, 0);
    // Each length-one document matches just one term; b=0 gives unit TF weight.
    EXPECT_DOUBLE_EQ(hits[0].score, std::log1p(2.5 / static_cast<double>(documents)));
    EXPECT_DOUBLE_EQ(hits[1].score, std::log1p(1.5 / static_cast<double>(documents)));
  };
  check(segment.search(terms, 2, 1.0, 0.0, *corpus));
  auto prepared = Bm25PreparedQuery::prepare(terms, 1.0, 0.0, corpus);
  check(segment.searchPhysicalRows(prepared, 2, positions));
}

TEST(Bm25SegmentTest, PhysicalRowTiesUseCanonicalPositionsBeforeTopK) {
  Bm25SegmentBuilder builder;
  for (size_t i = 0; i < 4; ++i) builder.addDocument("distributed search");
  TestFile segment_file;
  TestFile stats_file;
  builder.write(segment_file.path());
  builder.writeStatistics(stats_file.path());
  auto segment = Bm25Segment::load(segment_file.path(),
      Bm25Segment::residentBytesFromDisk(segment_file.path()));
  auto corpus = Bm25CorpusStats::load(stats_file.path(),
      Bm25CorpusStats::residentBytesFromDisk(stats_file.path()));
  const std::array<uint64_t, 4> positions{400, 10, 300, 0};
  auto ordinal = segment.search({"distributed", "search"}, 2, 1.2, 0.75, corpus);
  auto physical = segment.searchPhysicalRows({"distributed", "search"}, 2, 1.2, 0.75, corpus, positions);
  ASSERT_EQ(ordinal.size(), 2);
  ASSERT_EQ(physical.size(), 2);
  EXPECT_EQ(ordinal[0].document, 0);
  EXPECT_EQ(physical[0].document, 3);
  EXPECT_EQ(physical[1].document, 1);
  EXPECT_EQ(std::bit_cast<uint64_t>(ordinal[0].score), std::bit_cast<uint64_t>(physical[0].score));
  EXPECT_THROW(segment.searchPhysicalRows({"search"}, 2, 1.2, 0.75, corpus,
      std::array<uint64_t, 3>{0, 1, 2}), std::runtime_error);
  EXPECT_THROW(segment.searchPhysicalRows({"absent"}, 2, 1.2, 0.75, corpus,
      std::array<uint64_t, 4>{0, 4, 4, 8}), std::runtime_error);
  EXPECT_THROW(segment.searchPhysicalRows({}, 2, 1.2, 0.75, corpus,
      std::array<uint64_t, 4>{0, 1, 2, std::numeric_limits<uint64_t>::max()}), std::runtime_error);
}

TEST(Bm25SegmentTest, PhysicalRankingUsesTaskOwnerAndReleasesPostingScratch) {
  class MeasuredOwner final : public resource::OwnerMemoryResource {
   public:
    size_t current = 0;
    size_t peak = 0;
   private:
    void* do_allocate(size_t bytes, size_t alignment) override {
      auto* value = resource::standaloneHeapResource().allocate(bytes, alignment);
      current += bytes;
      peak = std::max(peak, current);
      return value;
    }
    void do_deallocate(void* value, size_t bytes, size_t alignment) override {
      current -= bytes;
      resource::standaloneHeapResource().deallocate(value, bytes, alignment);
    }
    bool do_is_equal(const resource::OwnerMemoryResource& other) const noexcept override {
      return this == &other;
    }
  } owner;
  Bm25SegmentBuilder builder;
  constexpr size_t count = 8193;
  std::vector<uint64_t> positions;
  std::vector<uint8_t> mask;
  for (size_t index = 0; index < count; ++index) {
    builder.addDocument(index % 2 == 0 ? "alpha beta gamma delta epsilon" : "alpha beta");
    positions.push_back(100 + count - index);
    mask.push_back(index % 3 != 0);
  }
  TestFile segment_file;
  TestFile stats_file;
  builder.write(segment_file.path());
  builder.writeStatistics(stats_file.path());
  auto segment = Bm25Segment::load(segment_file.path(), Bm25Segment::residentBytesFromDisk(segment_file.path()));
  auto corpus = std::make_shared<Bm25CorpusStats>(Bm25CorpusStats::load(
      stats_file.path(), Bm25CorpusStats::residentBytesFromDisk(stats_file.path())));
  const std::vector<std::string> terms{"alpha", "beta", "gamma", "delta", "epsilon"};
  auto query = Bm25PreparedQuery::prepare(terms, 1.2, 0.75, corpus);
  auto expected = segment.searchPhysicalRows(query, 127, positions);
  {
    auto actual = segment.searchPhysicalRows(query, 127, positions, owner);
    ASSERT_EQ(actual.size(), expected.size());
    EXPECT_GE(owner.peak, count * sizeof(uint64_t));
    EXPECT_EQ(owner.current, actual.capacity() * sizeof(Bm25SearchResult));
    for (size_t i = 0; i < actual.size(); ++i) {
      EXPECT_EQ(actual[i].document, expected[i].document);
      EXPECT_EQ(std::bit_cast<uint64_t>(actual[i].score), std::bit_cast<uint64_t>(expected[i].score));
    }
  }
  EXPECT_EQ(owner.current, 0);
  auto expectedFiltered = segment.searchEligiblePhysicalRows(query, 127, positions, mask);
  {
    auto actual = segment.searchEligiblePhysicalRows(query, 127, positions, mask, owner);
    ASSERT_EQ(actual.size(), expectedFiltered.size());
    EXPECT_EQ(owner.current, actual.capacity() * sizeof(Bm25SearchResult));
    for (size_t i = 0; i < actual.size(); ++i) {
      EXPECT_EQ(actual[i].document, expectedFiltered[i].document);
      EXPECT_EQ(std::bit_cast<uint64_t>(actual[i].score), std::bit_cast<uint64_t>(expectedFiltered[i].score));
    }
  }
  EXPECT_EQ(owner.current, 0);
}

TEST(Bm25SegmentTest, PhysicalRankingMatchesExhaustiveScoresAcrossPostingWindowsAndTies) {
  const std::vector<std::string> samples{"", "alpha beta", "alpha alpha beta", "gamma",
      "alpha beta", "beta 世界", "unrelated", "alpha beta gamma"};
  constexpr size_t count = 8193;
  Bm25SegmentBuilder builder;
  for (size_t index = 0; index < count; ++index) builder.addDocument(samples[index % samples.size()]);
  TestFile segment_file;
  TestFile stats_file;
  builder.write(segment_file.path());
  builder.writeStatistics(stats_file.path());
  auto segment = Bm25Segment::load(segment_file.path(),
      Bm25Segment::residentBytesFromDisk(segment_file.path()));
  auto corpus = Bm25CorpusStats::load(stats_file.path(),
      Bm25CorpusStats::residentBytesFromDisk(stats_file.path()));
  std::vector<uint64_t> ordered(count);
  std::iota(ordered.begin(), ordered.end(), 100);
  const auto compare = [&](const std::vector<uint64_t>& positions) {
    for (const auto& query : {std::vector<std::string>{"alpha", "beta", "alpha"},
                              std::vector<std::string>{"beta", "世界"},
                              std::vector<std::string>{"absent"}}) {
      auto exhaustive = segment.search(query, count, 1.2, 0.75, corpus);
      std::sort(exhaustive.begin(), exhaustive.end(), [&](const auto& left, const auto& right) {
        return left.score != right.score ? left.score > right.score
                                         : positions[left.document] < positions[right.document];
      });
      for (uint64_t limit : {1, 17, 4096, 8193}) {
        auto actual = segment.searchPhysicalRows(query, limit, 1.2, 0.75, corpus, positions);
        ASSERT_EQ(actual.size(), std::min<size_t>(exhaustive.size(), limit));
        for (size_t index = 0; index < actual.size(); ++index) {
          EXPECT_EQ(actual[index].document, exhaustive[index].document);
          EXPECT_EQ(std::bit_cast<uint64_t>(actual[index].score),
                    std::bit_cast<uint64_t>(exhaustive[index].score));
        }
      }
    }
  };
  compare(ordered);
  std::mt19937_64 random(261);
  std::shuffle(ordered.begin(), ordered.end(), random);
  compare(ordered);
}

TEST(Bm25SegmentTest, SingleDictionaryMatchScoresOnceAcrossDuplicateAndAbsentTerms) {
  Bm25SegmentBuilder builder;
  const std::vector<std::string> documents{"rare", "rare rare", "unrelated",
      "rare filler", "", "rare", "unrelated filler"};
  const std::array<uint64_t, 7> positions{200, 10, 60, 90, 80, 0, 100};
  for (const auto& text : documents) builder.addDocument(text);
  TestFile segment_file;
  TestFile stats_file;
  builder.write(segment_file.path());
  builder.writeStatistics(stats_file.path());
  auto segment = Bm25Segment::load(segment_file.path(),
      Bm25Segment::residentBytesFromDisk(segment_file.path()));
  auto corpus = Bm25CorpusStats::load(stats_file.path(),
      Bm25CorpusStats::residentBytesFromDisk(stats_file.path()));
  for (double k1 : {0.5, 1.2, 10.0}) {
    for (double b : {0.0, 0.75, 1.0}) {
      auto all = segment.search({"rare"}, documents.size(), k1, b, corpus);
      std::sort(all.begin(), all.end(), [&](const auto& left, const auto& right) {
        return left.score != right.score ? left.score > right.score
                                         : positions[left.document] < positions[right.document];
      });
      for (uint64_t limit : {1, 3, 7}) {
        auto actual = segment.searchPhysicalRows({"rare", "absent", "rare"},
            limit, k1, b, corpus, positions);
        auto direct = segment.searchPhysicalRows({"rare"}, limit, k1, b, corpus, positions);
        ASSERT_EQ(actual.size(), std::min<size_t>(all.size(), limit));
        ASSERT_EQ(direct.size(), actual.size());
        for (size_t index = 0; index < actual.size(); ++index) {
          EXPECT_EQ(actual[index].document, all[index].document);
          EXPECT_EQ(direct[index].document, actual[index].document);
          EXPECT_EQ(std::bit_cast<uint64_t>(actual[index].score),
                    std::bit_cast<uint64_t>(all[index].score));
          EXPECT_EQ(std::bit_cast<uint64_t>(direct[index].score),
                    std::bit_cast<uint64_t>(actual[index].score));
        }
      }
    }
  }
}

TEST(Bm25SegmentTest, PreparedQueryReusesOneCorpusAcrossActualSourceObjects) {
  constexpr size_t shard_count = 8;
  constexpr size_t rows = 64;
  std::vector<std::unique_ptr<TestFile>> files;
  std::vector<std::string> stats_paths;
  std::vector<Bm25Segment> segments;
  std::vector<std::vector<uint64_t>> positions;
  for (size_t shard = 0; shard < shard_count; ++shard) {
    Bm25SegmentBuilder builder;
    for (size_t row = 0; row < rows; ++row) {
      std::string text = row % 7 == 0 ? "" : "alpha beta gamma";
      if (row % 3 == 0) text.append(" alpha alpha ");
      if (shard % 2 == 0 && row == 1) text.append(" rare ");
      builder.addDocument(text);
    }
    auto segment_file = std::make_unique<TestFile>();
    auto stats_file = std::make_unique<TestFile>();
    builder.write(segment_file->path());
    builder.writeStatistics(stats_file->path());
    segments.push_back(Bm25Segment::load(segment_file->path(),
        Bm25Segment::residentBytesFromDisk(segment_file->path())));
    stats_paths.push_back(stats_file->path());
    files.push_back(std::move(segment_file));
    files.push_back(std::move(stats_file));
    std::vector<uint64_t> keys(rows);
    std::iota(keys.begin(), keys.end(), 100);
    if (shard % 2 == 0) std::reverse(keys.begin(), keys.end());
    positions.push_back(std::move(keys));
  }
  TestFile corpus_file;
  Bm25CorpusStats::mergeSortedShards(stats_paths, corpus_file.path());
  auto corpus = std::make_shared<Bm25CorpusStats>(Bm25CorpusStats::load(
      corpus_file.path(), Bm25CorpusStats::residentBytesFromDisk(corpus_file.path())));
  ASSERT_EQ(corpus->documentCount(), shard_count * rows);
  for (const auto& tokens : {std::vector<std::string>{"alpha", "alpha", "absent"},
                             std::vector<std::string>{"rare", "absent"},
                             std::vector<std::string>{"gamma", "beta", "alpha", "alpha"},
                             std::vector<std::string>{"absent"}, std::vector<std::string>{}}) {
    for (double k1 : {0.5, 1.2, 10.0}) {
      for (double b : {0.0, 0.75, 1.0}) {
        auto query = Bm25PreparedQuery::prepare(tokens, k1, b, corpus);
        for (size_t shard = 0; shard < shard_count; ++shard) {
          for (uint64_t limit : {1, 7, 64}) {
            const auto expected = segments[shard].searchPhysicalRows(tokens,
                limit, k1, b, *corpus, positions[shard]);
            const auto actual = segments[shard].searchPhysicalRows(query, limit, positions[shard]);
            ASSERT_EQ(actual.size(), expected.size());
            for (size_t index = 0; index < actual.size(); ++index) {
              EXPECT_EQ(actual[index].document, expected[index].document);
              EXPECT_EQ(std::bit_cast<uint64_t>(actual[index].score),
                        std::bit_cast<uint64_t>(expected[index].score));
            }
          }
        }
      }
    }
  }
}

TEST(Bm25SegmentTest, PreparedQueryRetainsCorpusAndRechecksEverySegment) {
  Bm25SegmentBuilder valid;
  valid.addDocument("alpha");
  Bm25SegmentBuilder invalid;
  invalid.addDocument("alpha");
  invalid.addDocument("alpha");
  Bm25SegmentBuilder corpus_builder;
  corpus_builder.addDocument("alpha");
  corpus_builder.addDocument("other");
  TestFile valid_file;
  TestFile invalid_file;
  TestFile corpus_file;
  valid.write(valid_file.path());
  invalid.write(invalid_file.path());
  corpus_builder.writeStatistics(corpus_file.path());
  auto first = Bm25Segment::load(valid_file.path(),
      Bm25Segment::residentBytesFromDisk(valid_file.path()));
  auto second = Bm25Segment::load(invalid_file.path(),
      Bm25Segment::residentBytesFromDisk(invalid_file.path()));
  auto corpus = std::make_shared<Bm25CorpusStats>(Bm25CorpusStats::load(
      corpus_file.path(), Bm25CorpusStats::residentBytesFromDisk(corpus_file.path())));
  std::weak_ptr<const Bm25CorpusStats> lease = corpus;
  EXPECT_THROW(Bm25PreparedQuery::prepare({"alpha"}, 0, 0.75, corpus), std::invalid_argument);
  EXPECT_THROW(Bm25PreparedQuery::prepare({"alpha"}, 1.2, 0.75, nullptr), std::invalid_argument);
  {
    auto query = Bm25PreparedQuery::prepare({"alpha", "alpha", "absent"}, 1.2, 0.75, corpus);
    corpus.reset();
    EXPECT_FALSE(lease.expired());
    EXPECT_EQ(first.searchPhysicalRows(query, 1, std::array<uint64_t, 1>{100}).size(), 1);
    // The weight was cached on an admissible one-posting segment, but the
    // next segment contradicts the same authoritative corpus frequency.
    EXPECT_THROW(second.searchPhysicalRows(query, 1, std::array<uint64_t, 2>{0, 1}),
                 std::runtime_error);
    EXPECT_THROW(first.searchPhysicalRows(query, 0, std::array<uint64_t, 1>{100}),
                 std::invalid_argument);
    auto moved = std::move(query);
    EXPECT_THROW(first.searchPhysicalRows(query, 1, std::array<uint64_t, 1>{100}),
                 std::invalid_argument);
    EXPECT_EQ(first.searchPhysicalRows(moved, 1, std::array<uint64_t, 1>{100}).size(), 1);
  }
  EXPECT_TRUE(lease.expired());
}

TEST(Bm25SegmentTest, QualifiedEligibilityPrecedesTopKAndPreservesGlobalScoreBits) {
  TestFile leftFile, rightFile, leftStats, rightStats, corpusFile;
  Bm25SegmentBuilder left, right;
  for (const auto* text : {"alpha alpha alpha alpha alpha", "alpha beta", "alpha beta", ""}) {
    left.addDocument(text);
  }
  for (const auto* text : {"alpha beta", "beta gamma", "alpha gamma", "delta"}) {
    right.addDocument(text);
  }
  left.write(leftFile.path()); left.writeStatistics(leftStats.path());
  right.write(rightFile.path()); right.writeStatistics(rightStats.path());
  Bm25CorpusStats::mergeSortedShards({leftStats.path(), rightStats.path()}, corpusFile.path());
  auto corpus = std::make_shared<Bm25CorpusStats>(Bm25CorpusStats::load(
      corpusFile.path(), std::numeric_limits<uint64_t>::max()));
  auto segment = Bm25Segment::load(leftFile.path(), std::numeric_limits<uint64_t>::max());
  const std::vector<uint64_t> positions{90, 20, 10, 40};
  const std::vector<uint8_t> eligible{0, 1, 1, 0}, all{1, 1, 1, 1}, none{0, 0, 0, 0};
  for (const auto& tokens : std::vector<std::vector<std::string>>{{"alpha"}, {"alpha", "beta", "beta"}}) {
    auto prepared = Bm25PreparedQuery::prepare(tokens, 1.2, 0.75, corpus);
    auto unfiltered = segment.searchPhysicalRows(prepared, 4, positions);
    if (tokens.size() == 1) {
      ASSERT_FALSE(unfiltered.empty());
      EXPECT_EQ(unfiltered.front().document, 0); // Unfiltered K=1 would discard both eligible matches.
    }
    auto allEligible = segment.searchEligiblePhysicalRows(prepared, 4, positions, all);
    ASSERT_EQ(allEligible.size(), unfiltered.size());
    for (size_t i = 0; i < unfiltered.size(); ++i) {
      EXPECT_EQ(allEligible[i].document, unfiltered[i].document);
      EXPECT_EQ(std::bit_cast<uint64_t>(allEligible[i].score), std::bit_cast<uint64_t>(unfiltered[i].score));
    }
    auto expected = unfiltered;
    std::erase_if(expected, [&](const auto& result) { return !eligible[result.document]; });
    ASSERT_EQ(expected.size(), 2);
    auto filtered = segment.searchEligiblePhysicalRows(prepared, 1, positions, eligible);
    ASSERT_EQ(filtered.size(), 1);
    EXPECT_EQ(filtered[0].document, expected[0].document);
    EXPECT_EQ(positions[filtered[0].document], 10);
    EXPECT_EQ(std::bit_cast<uint64_t>(filtered[0].score), std::bit_cast<uint64_t>(expected[0].score));
    EXPECT_TRUE(segment.searchEligiblePhysicalRows(prepared, 4, positions, none).empty());
  }
  auto prepared = Bm25PreparedQuery::prepare({"alpha"}, 1.2, 0.75, corpus);
  EXPECT_THROW(segment.searchEligiblePhysicalRows(prepared, 2, positions, {}), std::invalid_argument);
  EXPECT_THROW(segment.searchEligiblePhysicalRows(prepared, 2, positions,
      std::vector<uint8_t>{0, 1, 2, 0}), std::invalid_argument);
  EXPECT_THROW(segment.searchEligiblePhysicalRows(prepared, 2,
      std::vector<uint64_t>{90, 20, 20, 40}, eligible), std::runtime_error);
  auto emptyQuery = Bm25PreparedQuery::prepare({}, 1.2, 0.75, corpus);
  EXPECT_THROW(segment.searchEligiblePhysicalRows(emptyQuery, 2, positions,
      std::vector<uint8_t>{0, 1}), std::invalid_argument);
}

TEST(Bm25SegmentTest, CancellationDuringPostingTraversalOrFinalRankReleasesOwnerAndReplays) {
  constexpr size_t rows = 8193;
  Bm25SegmentBuilder builder;
  for (size_t i = 0; i < rows; ++i) {
    builder.addDocument(i % 5 == 0 ? "alpha beta gamma delta epsilon alpha" : "alpha beta gamma delta");
  }
  TestFile file, statistics;
  builder.write(file.path());
  builder.writeStatistics(statistics.path());
  auto segment = Bm25Segment::load(file.path(), Bm25Segment::residentBytesFromDisk(file.path()));
  auto corpus = std::make_shared<Bm25CorpusStats>(Bm25CorpusStats::load(
      statistics.path(), Bm25CorpusStats::residentBytesFromDisk(statistics.path())));
  std::vector<uint64_t> positions(rows);
  std::iota(positions.begin(), positions.end(), 100);
  std::vector<uint8_t> mask(rows, 1);
  for (size_t i = 0; i < rows; i += 3) mask[i] = 0;
  struct Cancelled {};
  for (const auto& terms : {std::vector<std::string>{"alpha"},
                            std::vector<std::string>{"alpha", "beta", "gamma", "delta", "epsilon"}}) {
    for (const bool filtered : {false, true}) {
      auto prepared = Bm25PreparedQuery::prepare(terms, 1.2, 0.75, corpus);
      pangrova::velox::ArtifactInputMemory owner(resource::standaloneHeapResource(), 2 << 20);
      const auto run = [&](const std::function<void()>& checkpoint) {
        return filtered ? segment.searchEligiblePhysicalRows(prepared, 1024, positions, mask, owner, checkpoint)
                        : segment.searchPhysicalRows(prepared, 1024, positions, owner, checkpoint);
      };
      const auto expected = segment.searchPhysicalRows(terms, rows, 1.2, 0.75, *corpus, positions);
      size_t checkpoints = 0;
      {
        const auto actual = run([&] { ++checkpoints; });
        size_t matched = 0;
        for (const auto& row : expected) {
          if (filtered && !mask[row.document]) continue;
          if (matched == actual.size()) break;
          EXPECT_EQ(actual[matched].document, row.document);
          EXPECT_EQ(std::bit_cast<uint64_t>(actual[matched].score), std::bit_cast<uint64_t>(row.score));
          ++matched;
        }
        EXPECT_EQ(matched, 1024);
      }
      EXPECT_EQ(owner.liveBytes(), 0);
      ASSERT_GT(checkpoints, 32);
      for (const auto stop : {size_t{1}, checkpoints / 2, checkpoints}) {
        size_t observed = 0;
        EXPECT_THROW(run([&] { if (++observed == stop) throw Cancelled{}; }), Cancelled);
        EXPECT_EQ(observed, stop);
        EXPECT_EQ(owner.liveBytes(), 0);
      }
      EXPECT_EQ(run([] {}).size(), 1024);
      EXPECT_EQ(owner.liveBytes(), 0);
    }
  }
}

TEST(Bm25SegmentTest, RejectsLoadBeforeExceedingResidentQuota) {
  Bm25SegmentBuilder builder;
  builder.addDocument("bounded immutable segment");
  TestFile file;
  builder.write(file.path());
  const uint64_t resident = Bm25Segment::residentBytesFromDisk(file.path());
  ASSERT_GT(resident, 0);

  EXPECT_THROW(
      Bm25Segment::load(file.path(), resident - 1),
      std::runtime_error);
}

TEST(Bm25SegmentTest, RejectsTruncatedSegment) {
  Bm25SegmentBuilder builder;
  builder.addDocument("complete segment");
  TestFile file;
  builder.write(file.path());
  std::filesystem::resize_file(
      file.path(), std::filesystem::file_size(file.path()) - 1);

  EXPECT_THROW(
      Bm25Segment::load(file.path(), 1024 * 1024),
      std::runtime_error);
}

// Independent 100-decimal-digit arithmetic evaluates the unreduced BM25
// equation, including log, from exact counts and the original binary64 inputs.
// These fixture scores are numerical oracles, never performance measurements.
double bm25Oracle(uint64_t documents, uint64_t tokens, uint64_t document_frequency,
    uint64_t term_frequency, uint64_t document_length, double k1, double b) {
  using Precise = boost::multiprecision::cpp_bin_float_100;
  const Precise average = Precise(tokens) / Precise(documents);
  const Precise inverse_document_frequency = log(Precise(1) +
      (Precise(documents) - Precise(document_frequency) + Precise(0.5)) /
      (Precise(document_frequency) + Precise(0.5)));
  const Precise frequency(term_frequency);
  const Precise score = inverse_document_frequency * frequency * (Precise(k1) + 1) /
      (frequency + Precise(k1) * (Precise(1) - Precise(b) +
          Precise(b) * Precise(document_length) / average));
  return score.convert_to<double>();
}

TEST(Bm25SegmentTest, DenseBatchMatchesSparseScoringAndOmitsAbsentTerms) {
  const std::vector<std::string> documents{
      "", "alpha alpha beta gamma", "beta beta gamma", "alpha",
      "gamma gamma alpha beta", "", "alpha beta gamma", "omega"};
  Bm25SegmentBuilder builder;
  std::vector<std::vector<std::string>> tokens;
  std::vector<int32_t> document_lengths;
  for (const auto& document : documents) {
    builder.addDocument(document);
    tokens.push_back(Bm25Analyzer::tokenize(document));
    document_lengths.push_back(static_cast<int32_t>(tokens.back().size()));
  }
  TestFile segment_file;
  TestFile statistics_file;
  builder.write(segment_file.path());
  builder.writeStatistics(statistics_file.path());
  const auto segment = Bm25Segment::load(segment_file.path(),
      Bm25Segment::residentBytesFromDisk(segment_file.path()));
  const auto corpus = Bm25CorpusStats::load(statistics_file.path(),
      Bm25CorpusStats::residentBytesFromDisk(statistics_file.path()));

  for (const auto& query : std::vector<std::vector<std::string>>{
           {"alpha"}, {"gamma", "alpha", "beta", "alpha", "absent"}, {"absent"}, {}}) {
    // The segment deduplicates the query. Supply the matching term-major rows.
    const std::unordered_set<std::string> terms(query.begin(), query.end());
    std::vector<double> idfs;
    std::vector<int32_t> frequencies;
    for (const auto& term : terms) {
      const double df = corpus.documentFrequency(term);
      idfs.push_back(std::log1p((corpus.documentCount() - df + 0.5) / (df + 0.5)));
      for (const auto& document : tokens) {
        frequencies.push_back(static_cast<int32_t>(
            std::count(document.begin(), document.end(), term)));
      }
    }
    for (const double k1 : {std::numeric_limits<double>::denorm_min(),
             0.25, 1.0, 1.2, 3.0, 1e200, std::numeric_limits<double>::max()}) {
      for (const double b : {0.0, 0.75, 1.0}) {
        std::vector<double> dense(documents.size(), 0.0);
        accumulateDenseBatchScores(idfs, frequencies, document_lengths,
            k1, b, corpus.averageDocumentLength(), dense);
        const auto ranked = segment.search(query, documents.size(), k1, b, corpus);
        std::vector<bool> matched(documents.size(), false);
        for (const auto& row : ranked) {
          ASSERT_TRUE(std::isfinite(dense[row.document]));
          // Dense and sparse arithmetic may round differently. Both evaluate
          // the same equation, including the stable large-k1 limit.
          EXPECT_NEAR(dense[row.document], row.score,
              2e-12 * std::max(1.0, std::abs(row.score)));
          matched[row.document] = true;
        }
        for (size_t document = 0; document < documents.size(); ++document) {
          if (!matched[document]) EXPECT_EQ(dense[document], 0.0);
        }
      }
    }
  }
}

TEST(Bm25SegmentTest, DenseBatchPreservesDirectArithmeticForOrdinaryInputs) {
  const std::vector<double> idfs{1.5, 0.9};
  const std::vector<int32_t> frequencies{2, 1, 0, 1, 0, 3};
  const std::vector<int32_t> lengths{100, 200, 38};
  constexpr double average_length = 113.25;
  for (const double k1 : {0.25, 1.2, 10.0}) {
    for (const double b : {0.0, 0.75, 1.0}) {
      std::vector<double> scores(lengths.size(), 0.0);
      accumulateDenseBatchScores(idfs, frequencies, lengths, k1, b, average_length, scores);
      for (size_t document = 0; document < lengths.size(); ++document) {
        double expected = 0.0;
        const double norm = (1.0 - b) + (b / average_length) * lengths[document];
        for (size_t term = 0; term < idfs.size(); ++term) {
          const double frequency = frequencies[term * lengths.size() + document];
          expected += idfs[term] * (frequency * (k1 + 1.0)) /
              (frequency + k1 * norm);
        }
        EXPECT_EQ(std::bit_cast<uint64_t>(expected),
            std::bit_cast<uint64_t>(scores[document]));
      }
    }
  }
}

TEST(Bm25SegmentTest, DocumentMergeRetainsAllOverlappingPostingContributionsAndExactTopK) {
  const std::vector<std::vector<std::string>> documents = {
      {"alpha", "alpha", "beta", "gamma"}, {"beta", "beta", "gamma"},
      {"alpha"}, {"gamma", "gamma", "alpha", "beta"}, {},
      {"alpha", "beta", "gamma"}};
  Bm25SegmentBuilder builder;
  uint64_t tokens = 0;
  for (const auto& document : documents) {
    std::string text;
    for (const auto& token : document) {
      text.append(token).append(" ");
    }
    builder.addDocument(text);
    tokens += document.size();
  }
  TestFile segment_file;
  TestFile statistics_file;
  builder.write(segment_file.path());
  builder.writeStatistics(statistics_file.path());
  auto segment = Bm25Segment::load(segment_file.path(),
      Bm25Segment::residentBytesFromDisk(segment_file.path()));
  auto corpus = Bm25CorpusStats::load(statistics_file.path(),
      Bm25CorpusStats::residentBytesFromDisk(statistics_file.path()));
  const std::vector<std::string> terms = {"alpha", "beta", "gamma"};
  const std::vector<std::string> query = {"gamma", "alpha", "beta", "alpha", "absent"};

  for (const double k1 : {std::numeric_limits<double>::denorm_min(),
                          1.2, std::numeric_limits<double>::max()}) {
    for (const double b : {0.0, 0.75, 1.0}) {
      const auto all = segment.search(query, documents.size(), k1, b, corpus);
      ASSERT_EQ(all.size(), 5);
      for (const auto& hit : all) {
        ASSERT_LT(hit.document, documents.size());
        const auto& document = documents[hit.document];
        double expected = 0.0;
        for (const auto& term : terms) {
          const auto frequency = std::count(document.begin(), document.end(), term);
          if (frequency == 0) continue;
          const auto df = std::count_if(documents.begin(), documents.end(),
              [&](const auto& row) {
                return std::find(row.begin(), row.end(), term) != row.end();
              });
          expected += bm25Oracle(documents.size(), tokens, df, frequency,
                                 document.size(), k1, b);
        }
        EXPECT_NEAR(hit.score, expected, expected * 1e-13);
      }
      for (const uint64_t limit : {1U, 2U, 4U, 5U, 7U}) {
        const auto top = segment.search(query, limit, k1, b, corpus);
        ASSERT_EQ(top.size(), std::min<size_t>(limit, all.size()));
        for (size_t index = 0; index < top.size(); ++index) {
          EXPECT_EQ(top[index].document, all[index].document);
          EXPECT_EQ(top[index].score, all[index].score);
        }
      }
    }
  }
}

TEST(Bm25SegmentTest, HighOverlapWindowsRetainCompleteScoresAndCanonicalFullOrdering) {
  const std::vector<std::string> terms{"alpha", "beta", "gamma", "delta",
      "epsilon", "zeta", "eta", "theta", "iota", "kappa", "lambda", "mu",
      "nu", "xi", "omicron", "pi"};
  constexpr size_t count = 8193;
  Bm25SegmentBuilder builder;
  uint64_t tokens = 0;
  for (size_t document = 0; document < count; ++document) {
    std::string text;
    for (const auto& term : terms) text.append(term).append(" ");
    tokens += terms.size();
    if (document % 3 == 0) {
      text.append("alpha alpha beta gamma ");
      tokens += 4;
    }
    if (document % 7 == 0) {
      text.append("rare ");
      ++tokens;
    }
    builder.addDocument(text);
  }
  TestFile segment_file;
  TestFile stats_file;
  builder.write(segment_file.path());
  builder.writeStatistics(stats_file.path());
  auto segment = Bm25Segment::load(segment_file.path(),
      Bm25Segment::residentBytesFromDisk(segment_file.path()));
  auto corpus = Bm25CorpusStats::load(stats_file.path(),
      Bm25CorpusStats::residentBytesFromDisk(stats_file.path()));
  std::vector<uint64_t> positions(count);
  for (size_t document = 0; document < count; ++document) {
    positions[document] = document * 7 + 100;
  }
  const auto compare = [&]() {
    for (size_t term_count : {2U, 4U, 8U, 16U}) {
      std::vector<std::string> query(terms.begin(), terms.begin() + term_count);
      query.push_back("alpha");
      query.push_back("absent");
      for (double k1 : {0.5, 1.2, 10.0}) {
        const double b = 0.75;
        auto exhaustive = segment.search(query, count, k1, b, corpus);
        ASSERT_EQ(exhaustive.size(), count);
        std::sort(exhaustive.begin(), exhaustive.end(), [&](const auto& left, const auto& right) {
          return left.score != right.score ? left.score > right.score
                                           : positions[left.document] < positions[right.document];
        });
        std::array<double, 4> expected_scores{};
        for (size_t shape = 0; shape < expected_scores.size(); ++shape) {
          const bool repeated = (shape & 2) != 0;
          const uint64_t length = terms.size() + (repeated ? 4 : 0) + (shape & 1);
          for (size_t index = 0; index < term_count; ++index) {
            const uint64_t frequency = repeated && index < 3 ? (index == 0 ? 3 : 2) : 1;
            expected_scores[shape] += bm25Oracle(count, tokens, count, frequency, length, k1, b);
          }
        }
        for (const auto& hit : exhaustive) {
          const size_t shape = (hit.document % 3 == 0 ? 2 : 0) + (hit.document % 7 == 0 ? 1 : 0);
          const double expected = expected_scores[shape];
          EXPECT_NEAR(hit.score, expected, expected * 1e-13);
        }
        for (uint64_t limit : {1, 17, 4096, 8193}) {
          auto actual = segment.searchPhysicalRows(query, limit, k1, b, corpus, positions);
          ASSERT_EQ(actual.size(), limit);
          for (size_t index = 0; index < actual.size(); ++index) {
            EXPECT_EQ(actual[index].document, exhaustive[index].document);
            EXPECT_EQ(std::bit_cast<uint64_t>(actual[index].score),
                      std::bit_cast<uint64_t>(exhaustive[index].score));
          }
        }
      }
    }
  };
  compare();
  std::mt19937_64 random(271);
  std::shuffle(positions.begin(), positions.end(), random);
  compare();
}

TEST(Bm25SegmentTest, SparseDocumentWindowsKeepBoundaryPostingsAndSkipEmptyRanges) {
  Bm25SegmentBuilder builder;
  const std::vector<uint32_t> expected = {0, 4095, 4096, 12288, 16386};
  for (uint32_t doc = 0; doc <= expected.back(); ++doc) {
    if (std::find(expected.begin(), expected.end(), doc) != expected.end()) {
      builder.addDocument(doc % 2 == 0 ? "alpha beta beta" : "alpha");
    } else {
      builder.addDocument("");
    }
  }
  TestFile segment_file;
  TestFile statistics_file;
  builder.write(segment_file.path());
  builder.writeStatistics(statistics_file.path());
  auto segment = Bm25Segment::load(segment_file.path(),
      Bm25Segment::residentBytesFromDisk(segment_file.path()));
  auto corpus = Bm25CorpusStats::load(statistics_file.path(),
      Bm25CorpusStats::residentBytesFromDisk(statistics_file.path()));
  const auto all = segment.search({"alpha", "beta", "alpha"}, 10, 1.2, 0.75, corpus);
  std::vector<uint32_t> matched;
  for (const auto& hit : all) {
    matched.push_back(hit.document);
    EXPECT_TRUE(std::isfinite(hit.score));
    EXPECT_GT(hit.score, 0.0);
  }
  std::sort(matched.begin(), matched.end());
  EXPECT_EQ(matched, expected);
  const auto top = segment.search({"alpha", "beta", "alpha"}, 3, 1.2, 0.75, corpus);
  ASSERT_EQ(top.size(), 3);
  ASSERT_EQ(all.size(), expected.size());
  for (size_t index = 0; index < top.size(); ++index) {
    EXPECT_EQ(top[index].document, all[index].document);
    EXPECT_EQ(top[index].score, all[index].score);
  }
}

TEST(Bm25SegmentTest, RejectsPostingListThatDoesNotProveStrictDocumentOrder) {
  Bm25SegmentBuilder builder;
  builder.addDocument("alpha");
  builder.addDocument("alpha");
  builder.addDocument("alpha");
  TestFile file;
  builder.write(file.path());
  const auto resident = Bm25Segment::residentBytesFromDisk(file.path());
  // A valid one-term segment ends with exactly three document/frequency
  // pairs. A repeated document ID violates that writer's list contract.
  constexpr size_t posting_bytes = 2 * sizeof(uint32_t);
  auto offset = std::filesystem::file_size(file.path()) - 3 * posting_bytes;
  {
    std::fstream output(file.path(), std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(output.good());
    output.seekp(static_cast<std::streamoff>(offset));
    const std::array<char, 4> repeated_document = {1, 0, 0, 0};
    output.write(repeated_document.data(), repeated_document.size());
    ASSERT_TRUE(output.good());
  }
  EXPECT_THROW(Bm25Segment::load(file.path(), resident), std::runtime_error);
}

TEST(Bm25SegmentTest, SparseGlobalAverageUsesActualMergedZeroLengthDocuments) {
  Bm25SegmentBuilder indexed;
  indexed.addDocument("alpha alpha beta beta");
  indexed.addDocument("alpha");
  Bm25SegmentBuilder empty_documents;
  for (int index = 0; index < 10; ++index) {
    empty_documents.addDocument("");
  }
  TestFile segment_file;
  TestFile indexed_statistics;
  TestFile empty_statistics;
  TestFile merged_statistics;
  indexed.write(segment_file.path());
  indexed.writeStatistics(indexed_statistics.path());
  empty_documents.writeStatistics(empty_statistics.path());
  Bm25CorpusStats::mergeSortedShards(
      {indexed_statistics.path(), empty_statistics.path()}, merged_statistics.path());
  auto segment = Bm25Segment::load(segment_file.path(),
      Bm25Segment::residentBytesFromDisk(segment_file.path()));
  auto corpus = Bm25CorpusStats::load(merged_statistics.path(),
      Bm25CorpusStats::residentBytesFromDisk(merged_statistics.path()));

  ASSERT_EQ(corpus.documentCount(), 12);
  ASSERT_EQ(corpus.totalDocumentLength(), 5);
  ASSERT_EQ(corpus.documentFrequency("alpha"), 2);
  ASSERT_EQ(corpus.documentFrequency("beta"), 1);
  EXPECT_DOUBLE_EQ(corpus.averageDocumentLength(), 5.0 / 12.0);
  const auto matches = segment.search({"alpha"}, 2, 1.2, 0.75, corpus);
  ASSERT_EQ(matches.size(), 2);
  EXPECT_EQ(matches[0].document, 1);
  EXPECT_EQ(matches[1].document, 0);
  for (const auto& match : matches) {
    const double expected = bm25Oracle(12, 5, 2,
        match.document == 0 ? 2 : 1, match.document == 0 ? 4 : 1, 1.2, 0.75);
    EXPECT_TRUE(std::isfinite(match.score));
    EXPECT_NEAR(match.score, expected, expected * 1e-13);
  }
}

TEST(Bm25SegmentTest, FiniteSaturationBoundariesPreserveTheSameHighPrecisionEquation) {
  Bm25SegmentBuilder builder;
  builder.addDocument("alpha alpha beta beta");
  builder.addDocument("alpha");
  TestFile segment_file;
  TestFile statistics_file;
  builder.write(segment_file.path());
  builder.writeStatistics(statistics_file.path());
  auto segment = Bm25Segment::load(segment_file.path(),
      Bm25Segment::residentBytesFromDisk(segment_file.path()));
  auto corpus = Bm25CorpusStats::load(statistics_file.path(),
      Bm25CorpusStats::residentBytesFromDisk(statistics_file.path()));
  ASSERT_EQ(corpus.documentCount(), 2);
  ASSERT_EQ(corpus.totalDocumentLength(), 5);
  EXPECT_DOUBLE_EQ(corpus.averageDocumentLength(), 2.5);
  for (double k1 : {std::numeric_limits<double>::denorm_min(),
      std::numeric_limits<double>::min(), 1.2,
      std::numeric_limits<double>::max()}) {
    for (double b : {0.0, 0.75, 1.0}) {
      const auto matches = segment.search({"alpha", "alpha"}, 2, k1, b, corpus);
      ASSERT_EQ(matches.size(), 2);
      EXPECT_GE(matches[0].score, matches[1].score);
      if (matches[0].score == matches[1].score) {
        EXPECT_LT(matches[0].document, matches[1].document);
      }
      for (const auto& match : matches) {
        const double expected = bm25Oracle(2, 5, 2,
            match.document == 0 ? 2 : 1, match.document == 0 ? 4 : 1, k1, b);
        EXPECT_TRUE(std::isfinite(match.score));
        EXPECT_NEAR(match.score, expected, expected * 1e-13);
      }
    }
  }
}

TEST(Bm25SegmentTest, UnitAverageRetainsTheExactCorpusDefinition) {
  Bm25SegmentBuilder builder;
  builder.addDocument("alpha alpha");
  builder.addDocument("");
  TestFile segment_file;
  TestFile statistics_file;
  builder.write(segment_file.path());
  builder.writeStatistics(statistics_file.path());
  auto segment = Bm25Segment::load(segment_file.path(),
      Bm25Segment::residentBytesFromDisk(segment_file.path()));
  auto corpus = Bm25CorpusStats::load(statistics_file.path(),
      Bm25CorpusStats::residentBytesFromDisk(statistics_file.path()));
  EXPECT_DOUBLE_EQ(corpus.averageDocumentLength(), 1.0);
  const auto matches = segment.search({"alpha"}, 2, 1.2, 0.75, corpus);
  ASSERT_EQ(matches.size(), 1);
  EXPECT_EQ(matches[0].document, 0);
  const double expected = bm25Oracle(2, 2, 1, 2, 2, 1.2, 0.75);
  EXPECT_NEAR(matches[0].score, expected, expected * 1e-13);
}

TEST(Bm25SegmentTest, AllZeroLengthDocumentsRemainLegalEmptyResults) {
  Bm25SegmentBuilder builder;
  for (int index = 0; index < 4; ++index) {
    builder.addDocument("");
  }
  TestFile segment_file;
  TestFile statistics_file;
  builder.write(segment_file.path());
  builder.writeStatistics(statistics_file.path());
  auto segment = Bm25Segment::load(segment_file.path(),
      Bm25Segment::residentBytesFromDisk(segment_file.path()));
  auto corpus = Bm25CorpusStats::load(statistics_file.path(),
      Bm25CorpusStats::residentBytesFromDisk(statistics_file.path()));
  EXPECT_EQ(corpus.documentCount(), 4);
  EXPECT_EQ(corpus.totalDocumentLength(), 0);
  EXPECT_DOUBLE_EQ(corpus.averageDocumentLength(), 0);
  EXPECT_TRUE(segment.search({"alpha"}, 2, 1.2, 0.75, corpus).empty());
  EXPECT_TRUE(segment.search({}, 2, 1.2, 0.75, corpus).empty());
}

TEST(Bm25SegmentTest, ContradictoryGlobalTokenCountsFailWithoutFabricatingScores) {
  Bm25SegmentBuilder builder;
  builder.addDocument("alpha alpha beta beta");
  builder.addDocument("alpha");
  TestFile segment_file;
  builder.write(segment_file.path());
  auto segment = Bm25Segment::load(segment_file.path(),
      Bm25Segment::residentBytesFromDisk(segment_file.path()));
  for (uint64_t tokens : {uint64_t{0}, uint64_t{4}}) {
    TestFile statistics_file;
    Bm25CorpusStats::writeShard(statistics_file.path(), 2, tokens,
        {{"alpha", 2}, {"beta", 1}});
    auto corpus = Bm25CorpusStats::load(statistics_file.path(),
        Bm25CorpusStats::residentBytesFromDisk(statistics_file.path()));
    EXPECT_THROW(segment.search({"alpha"}, 2, 1.2, 0.75, corpus), std::invalid_argument);
    EXPECT_THROW(segment.search({"absent"}, 2, 1.2, 0.75, corpus), std::invalid_argument);
  }
}

TEST(Bm25CorpusStatsTest, MergesSortedShardsWithBoundedFanIn) {
  TestFile first;
  TestFile second;
  TestFile merged;
  Bm25CorpusStats::writeShard(
      first.path(), 2, 6, {{"alpha", 2}, {"beta", 1}});
  Bm25CorpusStats::writeShard(
      second.path(), 3, 9, {{"alpha", 1}, {"gamma", 3}});

  Bm25CorpusStats::mergeSortedShards(
      {first.path(), second.path()}, merged.path());
  auto statistics = Bm25CorpusStats::load(
      merged.path(), Bm25CorpusStats::residentBytesFromDisk(merged.path()));

  EXPECT_EQ(statistics.documentCount(), 5);
  EXPECT_EQ(statistics.totalDocumentLength(), 15);
  EXPECT_DOUBLE_EQ(statistics.averageDocumentLength(), 3.0);
  EXPECT_EQ(statistics.documentFrequency("alpha"), 3);
  EXPECT_EQ(statistics.documentFrequency("beta"), 1);
  EXPECT_EQ(statistics.documentFrequency("gamma"), 3);
  EXPECT_EQ(statistics.documentFrequency("missing"), 0);
}

TEST(Bm25CorpusStatsTest, RejectsUnboundedReductionFanIn) {
  TestFile output;
  EXPECT_THROW(
      Bm25CorpusStats::mergeSortedShards(
          std::vector<std::string>(65, output.path()), output.path()),
      std::invalid_argument);
}

TEST(Bm25CorpusStatsTest, SparseIndexBoundsMemoryAndFindsBlockEdges) {
  TestFile file;
  std::vector<std::pair<std::string, uint64_t>> frequencies;
  frequencies.reserve(1025);
  for (int index = 0; index < 1025; ++index) {
    std::string suffix = std::to_string(index);
    frequencies.emplace_back(
        "term-" + std::string(4 - suffix.size(), '0') + suffix,
        static_cast<uint64_t>(1 + index % 7));
  }
  Bm25CorpusStats::writeShard(file.path(), 10, 100, frequencies);

  const uint64_t resident = Bm25CorpusStats::residentBytesFromDisk(file.path());
  auto statistics = Bm25CorpusStats::load(file.path(), resident);

  EXPECT_LT(resident, std::filesystem::file_size(file.path()) / 8);
  EXPECT_EQ(statistics.documentFrequency("term-0000"), 1);
  EXPECT_EQ(statistics.documentFrequency("term-0255"), 4);
  EXPECT_EQ(statistics.documentFrequency("term-0256"), 5);
  EXPECT_EQ(statistics.documentFrequency("term-1024"), 3);
  EXPECT_EQ(statistics.documentFrequency("term-1025"), 0);
  EXPECT_THROW(
      Bm25CorpusStats::load(file.path(), resident - 1),
      std::runtime_error);
}

TEST(Bm25CorpusStatsTest, ResidentSizingValidatesWithoutChangingTheAdmittedFootprint) {
  TestFile file;
  std::vector<std::pair<std::string, uint64_t>> terms;
  for (size_t ordinal = 0; ordinal < 769; ++ordinal) {
    auto suffix = std::to_string(ordinal);
    auto key = "term-" + std::string(5 - suffix.size(), '0') + suffix;
    if (ordinal % 256 == 0) key.append(64 * 1024, 'a');
    terms.emplace_back(std::move(key), 1);
  }
  Bm25CorpusStats::writeShard(file.path(), 1, terms.size(), terms);
  const uint64_t reserved = Bm25CorpusStats::residentBytesFromDisk(file.path());
  {
    const auto statistics = Bm25CorpusStats::load(file.path(), reserved);
    EXPECT_EQ(statistics.residentBytes(), reserved);
    EXPECT_EQ(statistics.documentFrequency(terms[256].first), 1);
    EXPECT_EQ(statistics.documentFrequency(terms[768].first), 1);
  }
  EXPECT_THROW(Bm25CorpusStats::load(file.path(), reserved - 1), std::runtime_error);

  // The pre-admission sizing pass retains complete validation, not just
  // header or index length estimation. An ordinary damaged term frequency
  // and a truncated sparse index cannot acquire a parsed-cache reservation.
  TestFile damaged;
  std::filesystem::copy_file(file.path(), damaged.path(), std::filesystem::copy_options::overwrite_existing);
  const uint64_t first_frequency = 64 + 4 + terms.front().first.size();
  {
    std::fstream output(damaged.path(), std::ios::binary | std::ios::in | std::ios::out);
    output.seekp(first_frequency);
    const std::array<char, sizeof(uint64_t)> zero{};
    output.write(zero.data(), static_cast<std::streamsize>(zero.size()));
  }
  EXPECT_THROW(Bm25CorpusStats::residentBytesFromDisk(damaged.path()), std::runtime_error);
  EXPECT_THROW(Bm25CorpusStats::load(damaged.path(), reserved), std::runtime_error);
  std::filesystem::resize_file(file.path(), std::filesystem::file_size(file.path()) - 1);
  EXPECT_THROW(Bm25CorpusStats::residentBytesFromDisk(file.path()), std::runtime_error);
  EXPECT_THROW(Bm25CorpusStats::load(file.path(), reserved), std::runtime_error);
}

TEST(Bm25CorpusStatsTest, RejectsTruncatedSparseIndex) {
  TestFile file;
  Bm25CorpusStats::writeShard(file.path(), 2, 4, {{"alpha", 1}});
  std::filesystem::resize_file(
      file.path(), std::filesystem::file_size(file.path()) - 1);

  EXPECT_THROW(
      Bm25CorpusStats::load(file.path(), 1024 * 1024),
      std::runtime_error);
}

}  // namespace
}  // namespace pangrova::text::bm25::test
