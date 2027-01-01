// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "engine/resource/OwnerMemoryResource.h"

namespace pangrova::text::bm25 {

class Bm25CorpusStats;

struct Bm25Posting final {
  uint32_t document{0};
  uint32_t term_frequency{0};
};

struct Bm25SearchResult final {
  uint32_t document{0};
  double score{0};
};

/** Incremental builder for one immutable source-object postings segment. */
class Bm25SegmentBuilder final {
 public:
  explicit Bm25SegmentBuilder(resource::OwnerMemoryResource& owner = resource::standaloneHeapResource());
  Bm25SegmentBuilder(const Bm25SegmentBuilder&) = delete;
  Bm25SegmentBuilder& operator=(const Bm25SegmentBuilder&) = delete;
  void addDocument(std::string_view text, const std::function<void()>& checkpoint = [] {});
  void write(const std::string& path, const std::function<void()>& checkpoint = [] {}) const;
  void writeStatistics(const std::string& path, const std::function<void()>& checkpoint = [] {}) const;
  uint64_t documentCount() const;
  uint64_t estimatedMemoryBytes() const;

 private:
  using Term = std::basic_string<char, std::char_traits<char>, resource::OwnerAllocator<char>>;
  struct TermHash {
    using is_transparent = void;
    size_t operator()(std::string_view term) const noexcept {
      return std::hash<std::string_view>{}(term);
    }
  };
  struct TermEqual {
    using is_transparent = void;
    bool operator()(std::string_view a, std::string_view b) const noexcept { return a == b; }
  };
  template <typename Value>
  using TermMap = std::unordered_map<Term, Value, TermHash, TermEqual,
      resource::OwnerAllocator<std::pair<const Term, Value>>>;
  using PostingList = resource::OwnerVector<Bm25Posting>;

  resource::OwnerMemoryResource& owner_;
  resource::OwnerVector<uint32_t> document_lengths_;
  TermMap<PostingList> postings_;
  uint64_t token_bytes_{0};
  uint64_t posting_count_{0};
};

/**
 * One task's prepared query over a retained immutable corpus generation.
 * Deduplicates terms once in the original contribution order, resolves each
 * weight only on its first actual local posting, and owns the corpus lease.
 * This non-copying scoring context is confined to its sequential task; it is
 * never a process-wide cache or persisted representation.
 */
class Bm25PreparedQuery final {
 public:
  static Bm25PreparedQuery prepare(
      const std::vector<std::string>& query_tokens,
      double k1,
      double b,
      std::shared_ptr<const Bm25CorpusStats> corpus_stats,
      const std::function<void()>& checkpoint = {});

  Bm25PreparedQuery(Bm25PreparedQuery&&) noexcept = default;
  Bm25PreparedQuery& operator=(Bm25PreparedQuery&&) noexcept = default;
  Bm25PreparedQuery(const Bm25PreparedQuery&) = delete;
  Bm25PreparedQuery& operator=(const Bm25PreparedQuery&) = delete;

 private:
  friend class Bm25Segment;
  struct TermWeight final {
    uint64_t document_frequency;
    double idf;
  };

  struct Term final {
    std::string text;
    std::optional<TermWeight> weight;
  };

  Bm25PreparedQuery() = default;

  std::shared_ptr<const Bm25CorpusStats> corpus_;
  uint64_t document_count_{0};
  uint64_t total_document_length_{0};
  double average_length_{0.0};
  double k1_{0.0};
  double b_{0.0};
  std::vector<Term> terms_;
};

/** Compact read-only BM25 segment used by the Native retrieval data plane. */
class Bm25Segment final {
 public:
  struct TermEntry final {
    std::string term;
    uint64_t posting_offset{0};
    uint32_t posting_count{0};
  };

  static Bm25Segment load(
      const std::string& path,
      uint64_t max_resident_bytes);
  static uint64_t residentBytesFromDisk(const std::string& path);

  // The query owner outlives returned results. Native operators supply their
  // existing task resource and checkpoint; standalone scoring uses the explicit heap owner.
  resource::OwnerVector<Bm25SearchResult> search(
      const std::vector<std::string>& query_tokens,
      uint64_t limit,
      double k1,
      double b,
      const Bm25CorpusStats& corpus_stats,
      resource::OwnerMemoryResource& owner = resource::standaloneHeapResource(),
      const std::function<void()>& checkpoint = {}) const;

  // Rank source-object candidates by score, then signed physical row position,
  // before bounded Top-K truncation. The immutable locator order may differ
  // from the segment's document insertion order.
  resource::OwnerVector<Bm25SearchResult> searchPhysicalRows(
      const std::vector<std::string>& query_tokens,
      uint64_t limit,
      double k1,
      double b,
      const Bm25CorpusStats& corpus_stats,
      std::span<const uint64_t> row_positions,
      resource::OwnerMemoryResource& owner = resource::standaloneHeapResource(),
      const std::function<void()>& checkpoint = {}) const;

  // Reuse the exact corpus-scoped query weights across independent source
  // objects. Every segment still verifies local corpus/postings consistency.
  resource::OwnerVector<Bm25SearchResult> searchPhysicalRows(
      Bm25PreparedQuery& query,
      uint64_t limit,
      std::span<const uint64_t> row_positions,
      resource::OwnerMemoryResource& owner = resource::standaloneHeapResource(),
      const std::function<void()>& checkpoint = {}) const;

  // Qualified filter-before-Top-K: one explicit 0/1 membership byte for
  // every indexed document ordinal from the exact source eligibility owner.
  // Corpus weights remain those of the retained full snapshot (not the mask).
  resource::OwnerVector<Bm25SearchResult> searchEligiblePhysicalRows(
      Bm25PreparedQuery& query,
      uint64_t limit,
      std::span<const uint64_t> row_positions,
      std::span<const uint8_t> document_eligibility,
      resource::OwnerMemoryResource& owner = resource::standaloneHeapResource(),
      const std::function<void()>& checkpoint = {}) const;

  uint64_t documentCount() const;
  uint64_t residentBytes() const;

 private:
  template <bool Filtered>
  resource::OwnerVector<Bm25SearchResult> searchPrepared(
      Bm25PreparedQuery& query,
      uint64_t limit,
      std::span<const uint64_t> row_positions,
      std::span<const uint8_t> document_eligibility,
      resource::OwnerMemoryResource& owner,
      const std::function<void()>& checkpoint) const;

  resource::OwnerVector<Bm25SearchResult> searchRanked(
      const std::vector<std::string>& query_tokens,
      uint64_t limit,
      double k1,
      double b,
      const Bm25CorpusStats& corpus_stats,
      std::span<const uint64_t> row_positions,
      resource::OwnerMemoryResource& owner,
      const std::function<void()>& checkpoint) const;

  std::vector<uint32_t> document_lengths_;
  std::vector<TermEntry> terms_;
  std::vector<Bm25Posting> postings_;
  uint64_t total_document_length_{0};
  uint64_t resident_bytes_{0};
};

}  // namespace pangrova::text::bm25
