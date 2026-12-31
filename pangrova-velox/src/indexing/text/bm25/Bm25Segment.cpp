// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "indexing/text/bm25/Bm25Segment.h"

#include <algorithm>
#include <cmath>
#include <fstream>
#include <limits>
#include <stdexcept>
#include <unordered_set>
#include <utility>

#include "indexing/text/bm25/Bm25Analyzer.h"
#include "indexing/text/bm25/Bm25CorpusStats.h"
#include "indexing/text/bm25/Bm25Scoring.h"

namespace pangrova::text::bm25 {
namespace {

constexpr uint64_t kMagic = 0x5047424D32350001ULL;
constexpr uint32_t kAnalyzerId = 1;
constexpr uint64_t kMaxTermBytes = 1ULL << 20;

uint64_t checkedAdd(uint64_t left, uint64_t right, const char* context) {
  if (right > std::numeric_limits<uint64_t>::max() - left) {
    throw std::runtime_error(std::string("BM25 size overflow: ") + context);
  }
  return left + right;
}

uint64_t checkedMultiply(uint64_t left, uint64_t right, const char* context) {
  if (left != 0 && right > std::numeric_limits<uint64_t>::max() / left) {
    throw std::runtime_error(std::string("BM25 size overflow: ") + context);
  }
  return left * right;
}

void writeU32(std::ostream& output, uint32_t value) {
  for (int shift = 0; shift < 32; shift += 8) {
    output.put(static_cast<char>((value >> shift) & 0xff));
  }
}

void writeU64(std::ostream& output, uint64_t value) {
  for (int shift = 0; shift < 64; shift += 8) {
    output.put(static_cast<char>((value >> shift) & 0xff));
  }
}

uint32_t readU32(std::istream& input, const char* context) {
  uint32_t value = 0;
  for (int shift = 0; shift < 32; shift += 8) {
    const int byte = input.get();
    if (byte == std::char_traits<char>::eof()) {
      throw std::runtime_error(std::string("Truncated BM25 segment: ") + context);
    }
    value |= static_cast<uint32_t>(static_cast<unsigned char>(byte)) << shift;
  }
  return value;
}

uint64_t readU64(std::istream& input, const char* context) {
  uint64_t value = 0;
  for (int shift = 0; shift < 64; shift += 8) {
    const int byte = input.get();
    if (byte == std::char_traits<char>::eof()) {
      throw std::runtime_error(std::string("Truncated BM25 segment: ") + context);
    }
    value |= static_cast<uint64_t>(static_cast<unsigned char>(byte)) << shift;
  }
  return value;
}

// Share one operation counter across scans and comparator copies. Existing
// task owners decide cancellation; standalone math may omit the callback.
class SearchCheckpoint final {
 public:
  explicit SearchCheckpoint(const std::function<void()>& checkpoint)
      : checkpoint_(checkpoint), until_poll_(checkpoint ? 1 : std::numeric_limits<size_t>::max()) {}
  bool active() const { return static_cast<bool>(checkpoint_); }
  void poll() {
    // Comparator and posting hot loops pay only one predictable countdown.
    // The existing task callback is consulted once per bounded interval.
    if (--until_poll_ == 0) {
      check();
      until_poll_ = 256;
    }
  }
  void window(size_t index) const {
    if ((index % 256) == 0) check();
  }
  void check() const {
    if (checkpoint_) checkpoint_();
  }
 private:
  const std::function<void()>& checkpoint_;
  size_t until_poll_;
};

// The serialized writer appends one posting per term per document, in
// strictly increasing document order. Each cursor retains only a term's
// current posting, end and immutable corpus contribution.
struct PostingCursor final {
  uint64_t offset;
  uint64_t end;
  double idf;
};

struct PhysicalRankOrder final {
  std::span<const uint64_t> row_positions;
  uint64_t key(uint32_t document) const {
    return row_positions.empty() ? document : row_positions[document];
  }
  bool operator()(const Bm25SearchResult& left, const Bm25SearchResult& right) const {
    return left.score > right.score ||
        (left.score == right.score && key(left.document) < key(right.document));
  }
};

// A single bounded ranking owner shared by both posting traversal paths.
class PostingTopK final {
 public:
  PostingTopK(uint64_t limit, std::span<const uint64_t> row_positions,
      resource::OwnerMemoryResource& owner)
      : limit_(limit), better_{row_positions}, top_(&owner) {}

  void retain(uint32_t document, double score) {
    Bm25SearchResult candidate{document, score};
    if (top_.size() < limit_) {
      top_.push_back(candidate);
      std::push_heap(top_.begin(), top_.end(), better_);
    } else if (better_(candidate, top_.front())) {
      std::pop_heap(top_.begin(), top_.end(), better_);
      top_.back() = candidate;
      std::push_heap(top_.begin(), top_.end(), better_);
    }
  }

  resource::OwnerVector<Bm25SearchResult> finish(SearchCheckpoint& work) {
    // The heap already contains the complete bounded result. Order that
    // storage in place instead of extracting and then sorting a second vector.
    work.check();
    if (work.active()) {
      std::sort(top_.begin(), top_.end(), [&](const auto& left, const auto& right) {
        work.poll();
        return better_(left, right);
      });
    } else {
      std::sort(top_.begin(), top_.end(), better_);
    }
    work.check();
    return std::move(top_);
  }

 private:
  uint64_t limit_;
  PhysicalRankOrder better_;
  resource::OwnerVector<Bm25SearchResult> top_;
};

void addPostingContribution(double& score, const Bm25Posting& posting,
    double idf, double k1, double normalization) {
  addTermContribution(score, posting.term_frequency, idf, k1, normalization);
  if (!std::isfinite(score)) {
    throw std::runtime_error("BM25 score is not finite");
  }
}

template <bool Filtered>
resource::OwnerVector<Bm25SearchResult> searchSinglePosting(
    const PostingCursor& cursor, const std::vector<Bm25Posting>& postings,
    const std::vector<uint32_t>& lengths, uint64_t limit,
    double k1, double b, double average_length, std::span<const uint64_t> row_positions,
    std::span<const uint8_t> document_eligibility, resource::OwnerMemoryResource& owner,
    SearchCheckpoint& work) {
  PostingTopK top(limit, row_positions, owner);
  // Each document appears once in this sorted term stream. No window scratch
  // or second pass over touched rows is required before bounded Top-K.
  for (uint64_t offset = cursor.offset; offset < cursor.end; ++offset) {
    work.window(static_cast<size_t>(offset));
    const auto& posting = postings.at(offset);
    if constexpr (Filtered) {
      if (!document_eligibility[posting.document]) continue;
    }
    double score = 0.0;
    addPostingContribution(score, posting, cursor.idf, k1,
        normalizedLength(lengths.at(posting.document), b, average_length));
    top.retain(posting.document, score);
  }
  return top.finish(work);
}

template <bool ReuseNormalization, bool Filtered>
resource::OwnerVector<Bm25SearchResult> searchPostingWindows(
    resource::OwnerVector<PostingCursor> cursors, const std::vector<Bm25Posting>& postings,
    const std::vector<uint32_t>& lengths, uint64_t limit,
    double k1, double b, double average_length, std::span<const uint64_t> row_positions,
    std::span<const uint8_t> document_eligibility, resource::OwnerMemoryResource& owner,
    SearchCheckpoint& work) {
  constexpr size_t kDocumentWindow = 4096;
  const size_t window_size = std::min(kDocumentWindow, lengths.size());
  resource::OwnerVector<double> scores(window_size, &owner);
  resource::OwnerVector<uint8_t> present(window_size, &owner);
  resource::OwnerVector<uint32_t> touched(&owner);
  touched.reserve(window_size);
  resource::OwnerVector<double> normalized_lengths(&owner);
  if constexpr (ReuseNormalization) {
    normalized_lengths.resize(window_size);
  }
  PostingTopK top(limit, row_positions, owner);
  // Complete every matching term in the original iteration order. Fixed
  // scratch holds one window and sorted postings skip empty document gaps.
  while (!cursors.empty()) {
    work.check();
    uint32_t begin = std::numeric_limits<uint32_t>::max();
    for (const auto& cursor : cursors) {
      work.poll();
      begin = std::min(begin, postings.at(cursor.offset).document);
    }
    const uint64_t end = static_cast<uint64_t>(begin) + window_size;
    for (auto& cursor : cursors) {
      work.check();
      for (; cursor.offset < cursor.end; ++cursor.offset) {
        work.window(static_cast<size_t>(cursor.offset));
        const auto& posting = postings.at(cursor.offset);
        if (posting.document >= end) break;
        if constexpr (Filtered) {
          if (!document_eligibility[posting.document]) continue;
        }
        const uint32_t index = posting.document - begin;
        if (!present[index]) {
          present[index] = 1;
          scores[index] = 0.0;
          touched.push_back(index);
          if constexpr (ReuseNormalization) {
            normalized_lengths[index] = normalizedLength(lengths.at(posting.document), b, average_length);
          }
        }
        double normalization;
        if constexpr (ReuseNormalization) {
          normalization = normalized_lengths[index];
        } else {
          normalization = normalizedLength(lengths.at(posting.document), b, average_length);
        }
        addPostingContribution(scores[index], posting, cursor.idf, k1, normalization);
      }
    }
    for (size_t i = 0; i < touched.size(); ++i) {
      work.window(i);
      const auto index = touched[i];
      top.retain(begin + index, scores[index]);
      present[index] = 0;
    }
    touched.clear();
    // Stable compaction preserves the original term iteration order.
    std::erase_if(cursors, [&](const PostingCursor& cursor) {
      work.poll();
      return cursor.offset == cursor.end;
    });
  }
  return top.finish(work);
}

void requireScoringParameters(double k1, double b) {
  if (!std::isfinite(k1) || k1 <= 0 || !std::isfinite(b) || b < 0 || b > 1) {
    throw std::invalid_argument("BM25 search parameters are outside safe bounds");
  }
}

template <typename Visitor, typename Reserve>
void visitUniqueQueryTerms(const std::vector<std::string>& tokens,
    Visitor visit, Reserve reserve, SearchCheckpoint& work) {
  work.check();
  if (tokens.size() == 1) {
    visit(tokens.front());
    return;
  }
  // Keep the original deduplication and iteration order. Changing to sorted
  // terms would change document score bits for multi-term contributions.
  std::unordered_set<std::string> unique(tokens.begin(), tokens.end());
  work.check();
  reserve(unique.size());
  for (const auto& term : unique) {
    work.poll();
    visit(term);
  }
}

std::pair<uint64_t, double> corpusTermWeight(
    const Bm25CorpusStats& corpus, const std::string& term) {
  const uint64_t df = corpus.documentFrequency(term);
  // The validated complement can be small even when both counts exceed 2^53.
  const uint64_t missing = corpus.documentCount() - df;
  const double idf = std::log1p(
      (static_cast<double>(missing) + 0.5) / (static_cast<double>(df) + 0.5));
  return {df, idf};
}

struct CorpusScoring final {
  uint64_t document_count;
  uint64_t total_document_length;
  double average_length;
  double k1;
  double b;
};

std::span<const uint64_t> physicalRankKeys(
    size_t document_count, std::span<const uint64_t> row_positions,
    resource::OwnerMemoryResource& owner, SearchCheckpoint& work) {
  work.check();
  if (row_positions.size() != document_count) {
    throw std::runtime_error("BM25 row locator count differs from document count");
  }
  bool increasing = true;
  for (size_t index = 0; index < row_positions.size(); ++index) {
    work.window(index);
    if (row_positions[index] > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
      throw std::runtime_error("BM25 physical row position exceeds signed range");
    }
    if (index != 0 && row_positions[index - 1] >= row_positions[index]) {
      increasing = false;
    }
  }
  // The common ordered scan proves uniqueness without allocation. Legacy
  // unordered locators are legal; a compact temporary sort (released before
  // scoring) proves exact uniqueness without one hash-table node per row.
  if (!increasing) {
    resource::OwnerVector<uint64_t> ordered(row_positions.begin(), row_positions.end(), &owner);
    bool duplicate;
    if (work.active()) {
      std::sort(ordered.begin(), ordered.end(), [&](uint64_t left, uint64_t right) {
        work.poll();
        return left < right;
      });
      duplicate = std::adjacent_find(ordered.begin(), ordered.end(), [&](uint64_t left, uint64_t right) {
        work.poll();
        return left == right;
      }) != ordered.end();
    } else {
      std::sort(ordered.begin(), ordered.end());
      duplicate = std::adjacent_find(ordered.begin(), ordered.end()) != ordered.end();
    }
    if (duplicate) {
      throw std::runtime_error("BM25 row locators are not unique");
    }
  }
  // A proven strictly increasing physical locator has exactly the ordinal
  // ordering. Keep arbitrary legacy locators on the physical-key path.
  return increasing ? std::span<const uint64_t>{} : row_positions;
}

template <bool Filtered, typename VisitTerms>
resource::OwnerVector<Bm25SearchResult> searchWithWeights(
    const std::vector<Bm25Segment::TermEntry>& dictionary,
    const std::vector<Bm25Posting>& postings,
    const std::vector<uint32_t>& lengths,
    uint64_t segment_total_length,
    const CorpusScoring& scoring,
    bool query_empty,
    uint64_t limit,
    std::span<const uint64_t> row_positions,
    std::span<const uint8_t> document_eligibility,
    resource::OwnerMemoryResource& owner, SearchCheckpoint& work, VisitTerms visit_terms) {
  work.check();
  if (limit == 0) {
    throw std::invalid_argument("BM25 search parameters are outside safe bounds");
  }
  requireScoringParameters(scoring.k1, scoring.b);
  if (lengths.empty() || query_empty) {
    return resource::OwnerVector<Bm25SearchResult>(&owner);
  }
  if (scoring.document_count < lengths.size() ||
      scoring.total_document_length < segment_total_length) {
    throw std::invalid_argument(
        "BM25 corpus statistics contain fewer documents or tokens than the segment");
  }
  resource::OwnerVector<PostingCursor> cursors(&owner);
  const auto append = [&](const std::string& query, auto load_weight) {
    work.poll();
    auto term = std::lower_bound(
        dictionary.begin(), dictionary.end(), query,
        [](const Bm25Segment::TermEntry& entry, const std::string& value) {
          return entry.term < value;
        });
    if (term == dictionary.end() || term->term != query) return;
    const auto [df, idf] = load_weight();
    if (df < term->posting_count || df > scoring.document_count) {
      throw std::runtime_error(
          "BM25 corpus statistics differ from the postings segment");
    }
    // A positive posting requires positive corpus token statistics, even
    // when the generation's precomputed query weight has no local postings.
    if (!std::isfinite(scoring.average_length) || scoring.average_length <= 0) {
      throw std::runtime_error("BM25 matching postings require positive corpus token statistics");
    }
    cursors.push_back(PostingCursor{
        term->posting_offset, term->posting_offset + term->posting_count, idf});
  };
  visit_terms(append, [&](size_t count) {
    cursors.reserve(std::min(count, dictionary.size()));
  });
  work.check();
  if (cursors.empty()) return resource::OwnerVector<Bm25SearchResult>(&owner);
  if (cursors.size() == 1) {
    return searchSinglePosting<Filtered>(cursors.front(), postings, lengths,
        limit, scoring.k1, scoring.b, scoring.average_length, row_positions, document_eligibility, owner, work);
  }
  uint64_t matching_postings = 0;
  for (const auto& cursor : cursors) {
    work.poll();
    matching_postings += cursor.end - cursor.offset;
  }
  // Preserve the existing bounded normalization decision and arithmetic order.
  constexpr uint64_t kNormalizationReuseMultiplicity = 4;
  if (matching_postings / lengths.size() >= kNormalizationReuseMultiplicity) {
    return searchPostingWindows<true, Filtered>(std::move(cursors), postings, lengths,
        limit, scoring.k1, scoring.b, scoring.average_length, row_positions, document_eligibility, owner, work);
  }
  return searchPostingWindows<false, Filtered>(std::move(cursors), postings, lengths,
      limit, scoring.k1, scoring.b, scoring.average_length, row_positions, document_eligibility, owner, work);
}

struct Header final {
  uint64_t document_count;
  uint64_t term_count;
  uint64_t posting_count;
  uint64_t total_document_length;
  uint64_t resident_bytes;
};

Header readHeader(std::istream& input) {
  if (readU64(input, "magic") != kMagic ||
      readU64(input, "analyzer") != kAnalyzerId) {
    throw std::runtime_error("BM25 segment format identity is invalid");
  }
  Header header{
      readU64(input, "document count"),
      readU64(input, "term count"),
      readU64(input, "posting count"),
      readU64(input, "total document length"),
      readU64(input, "resident bytes")};
  if (header.document_count > std::numeric_limits<uint32_t>::max() ||
      header.term_count > std::numeric_limits<uint32_t>::max() ||
      header.posting_count > std::numeric_limits<uint32_t>::max() ||
      header.resident_bytes < sizeof(Bm25Segment)) {
    throw std::runtime_error("BM25 segment header exceeds safe bounds");
  }
  return header;
}

uint64_t structuralBytes(
    uint64_t documents,
    uint64_t terms,
    uint64_t postings,
    uint64_t term_bytes) {
  uint64_t bytes = sizeof(Bm25Segment);
  bytes = checkedAdd(bytes, checkedMultiply(documents, sizeof(uint32_t), "documents"), "documents");
  bytes = checkedAdd(bytes, checkedMultiply(terms, sizeof(Bm25Segment::TermEntry), "terms"), "terms");
  bytes = checkedAdd(bytes, checkedMultiply(postings, sizeof(Bm25Posting), "postings"), "postings");
  return checkedAdd(bytes, term_bytes, "term bytes");
}

}  // namespace

Bm25SegmentBuilder::Bm25SegmentBuilder(resource::OwnerMemoryResource& owner)
    : owner_(owner), document_lengths_(&owner),
      postings_(0, TermHash{}, TermEqual{}, &owner) {}

void Bm25SegmentBuilder::addDocument(std::string_view text, const std::function<void()>& checkpoint) {
  checkpoint();
  if (document_lengths_.size() >= std::numeric_limits<uint32_t>::max()) {
    throw std::runtime_error("BM25 segment document count exceeds uint32 range");
  }
  uint32_t staged_token_count = 0;
  uint64_t staged_token_bytes = 0;
  TermMap<uint32_t> frequencies(0, TermHash{}, TermEqual{}, &owner_);
  // Stage only distinct terms and their counts, rather than retaining every
  // token occurrence until the document finishes. Validation failures leave
  // all previously committed document ordinals and postings unchanged.
  Bm25Analyzer::visitOwnedTokens(text, [&](OwnedToken&& token) {
    if (staged_token_count == std::numeric_limits<uint32_t>::max()) {
      throw std::runtime_error("BM25 document token count exceeds uint32 range");
    }
    ++staged_token_count;
    auto [entry, inserted] = frequencies.try_emplace(std::move(token), 0);
    if (inserted) {
      staged_token_bytes = checkedAdd(staged_token_bytes, entry->first.size(), "tokens");
    }
    ++entry->second;  // The checked total token count also bounds frequency.
  }, owner_, checkpoint);
  const auto next_token_bytes = checkedAdd(token_bytes_, staged_token_bytes, "tokens");
  const auto next_posting_count =
      checkedAdd(posting_count_, frequencies.size(), "posting count");

  const uint32_t document = static_cast<uint32_t>(document_lengths_.size());
  checkpoint();
  document_lengths_.push_back(staged_token_count);
  size_t work = 0;
  while (!frequencies.empty()) {
    if ((++work % 4096) == 0) checkpoint();
    // Move the owner-backed key only for a genuinely new persistent term.
    // The node is destroyed immediately; no second copy of its long text.
    auto term = frequencies.extract(frequencies.begin());
    auto entry = postings_.try_emplace(std::move(term.key()), &owner_).first;
    entry->second.push_back({document, term.mapped()});
  }
  token_bytes_ = next_token_bytes;
  posting_count_ = next_posting_count;
}

void Bm25SegmentBuilder::write(const std::string& path, const std::function<void()>& checkpoint) const {
  checkpoint();
  size_t work = 0;
  const auto live = [&] { if ((++work % 4096) == 0) checkpoint(); };
  resource::OwnerVector<std::pair<std::string_view, const PostingList*>> terms(&owner_);
  terms.reserve(postings_.size());
  uint64_t term_bytes = 0;
  for (const auto& [term, postings] : postings_) {
    live();
    terms.emplace_back(std::string_view(term.data(), term.size()), &postings);
    term_bytes = checkedAdd(term_bytes, term.size(), "term bytes");
  }
  std::sort(terms.begin(), terms.end(), [&](const auto& left, const auto& right) {
    live();
    return left.first < right.first;
  });
  uint64_t total_length = 0;
  for (uint32_t length : document_lengths_) {
    live();
    total_length = checkedAdd(total_length, length, "document lengths");
  }
  const uint64_t resident = structuralBytes(
      document_lengths_.size(), terms.size(), posting_count_, term_bytes);
  resource::OwnerVector<char> stream_buffer(8192, &owner_);
  std::ofstream output;
  output.rdbuf()->pubsetbuf(stream_buffer.data(), stream_buffer.size());
  output.open(path, std::ios::binary | std::ios::trunc);
  if (!output) {
    throw std::runtime_error("Cannot create BM25 segment: " + path);
  }
  for (uint64_t value : {kMagic, static_cast<uint64_t>(kAnalyzerId),
                         static_cast<uint64_t>(document_lengths_.size()),
                         static_cast<uint64_t>(terms.size()), posting_count_,
                         total_length, resident}) {
    writeU64(output, value);
  }
  for (uint32_t length : document_lengths_) {
    live();
    writeU32(output, length);
  }
  uint64_t offset = 0;
  for (const auto& [term, postings] : terms) {
    live();
    if (term.empty() || term.size() > kMaxTermBytes ||
        term.size() > std::numeric_limits<uint32_t>::max() ||
        postings->size() > std::numeric_limits<uint32_t>::max()) {
      throw std::runtime_error("BM25 term metadata exceeds safe bounds");
    }
    writeU32(output, static_cast<uint32_t>(term.size()));
    output.write(term.data(), static_cast<std::streamsize>(term.size()));
    writeU64(output, offset);
    writeU32(output, static_cast<uint32_t>(postings->size()));
    offset = checkedAdd(offset, postings->size(), "posting offset");
  }
  for (const auto& [term, postings] : terms) {
    static_cast<void>(term);
    for (const auto& posting : *postings) {
      live();
      writeU32(output, posting.document);
      writeU32(output, posting.term_frequency);
    }
  }
  checkpoint();
  output.flush();
  if (!output) {
    throw std::runtime_error("Cannot finish BM25 segment: " + path);
  }
  output.close();
  if (!output) {
    throw std::runtime_error("Cannot close BM25 segment: " + path);
  }
  checkpoint();
}

void Bm25SegmentBuilder::writeStatistics(const std::string& path,
    const std::function<void()>& checkpoint) const {
  checkpoint();
  size_t work = 0;
  const auto live = [&] { if ((++work % 4096) == 0) checkpoint(); };
  uint64_t total_length = 0;
  for (uint32_t length : document_lengths_) {
    live();
    total_length = checkedAdd(total_length, length, "document lengths");
  }
  resource::OwnerVector<std::pair<std::string_view, uint64_t>> frequencies(&owner_);
  frequencies.reserve(postings_.size());
  for (const auto& [term, postings] : postings_) {
    live();
    frequencies.emplace_back(std::string_view(term.data(), term.size()), postings.size());
  }
  std::sort(frequencies.begin(), frequencies.end(), [&](const auto& left, const auto& right) {
    live();
    return left < right;
  });
  Bm25CorpusStats::writeSortedShard(
      path, document_lengths_.size(), total_length, frequencies, owner_, checkpoint);
}

uint64_t Bm25SegmentBuilder::documentCount() const {
  return document_lengths_.size();
}

uint64_t Bm25SegmentBuilder::estimatedMemoryBytes() const {
  return structuralBytes(
      document_lengths_.size(), postings_.size(), posting_count_, token_bytes_);
}

Bm25Segment Bm25Segment::load(
    const std::string& path,
    uint64_t max_resident_bytes) {
  std::ifstream input(path, std::ios::binary);
  if (!input) {
    throw std::runtime_error("Cannot open BM25 segment: " + path);
  }
  const Header header = readHeader(input);
  if (header.resident_bytes > max_resident_bytes) {
    throw std::runtime_error("BM25 segment exceeds its resident memory reservation");
  }
  Bm25Segment result;
  result.total_document_length_ = header.total_document_length;
  result.resident_bytes_ = header.resident_bytes;
  result.document_lengths_.reserve(header.document_count);
  uint64_t computed_length = 0;
  for (uint64_t index = 0; index < header.document_count; ++index) {
    uint32_t length = readU32(input, "document length");
    result.document_lengths_.push_back(length);
    computed_length = checkedAdd(computed_length, length, "document length");
  }
  if (computed_length != header.total_document_length) {
    throw std::runtime_error("BM25 document statistics are inconsistent");
  }
  result.terms_.reserve(header.term_count);
  uint64_t term_bytes = 0;
  uint64_t expected_offset = 0;
  std::string previous;
  for (uint64_t index = 0; index < header.term_count; ++index) {
    const uint32_t length = readU32(input, "term length");
    if (length == 0 || length > kMaxTermBytes) {
      throw std::runtime_error("BM25 term length is outside safe bounds");
    }
    std::string term(length, '\0');
    input.read(term.data(), length);
    if (!input || (!previous.empty() && term <= previous)) {
      throw std::runtime_error("BM25 term dictionary is invalid or unsorted");
    }
    const uint64_t offset = readU64(input, "posting offset");
    const uint32_t count = readU32(input, "posting count");
    if (count == 0 || offset != expected_offset ||
        count > header.posting_count -
            std::min(header.posting_count, offset)) {
      throw std::runtime_error("BM25 posting range is invalid");
    }
    result.terms_.push_back({term, offset, count});
    previous = std::move(term);
    term_bytes = checkedAdd(term_bytes, length, "term bytes");
    expected_offset = checkedAdd(expected_offset, count, "posting offset");
  }
  if (expected_offset != header.posting_count ||
      structuralBytes(header.document_count, header.term_count,
                      header.posting_count, term_bytes) !=
          header.resident_bytes) {
    throw std::runtime_error("BM25 segment resident-size declaration is invalid");
  }
  result.postings_.reserve(header.posting_count);
  // Verify the writer's existing posting-order contract while reading
  // each list. Without this proof a document-at-a-time merge cannot safely
  // combine all contributions. Never silently reorder legacy input.
  for (const auto& term : result.terms_) {
    uint32_t previous_document = 0;
    for (uint64_t index = 0; index < term.posting_count; ++index) {
      Bm25Posting posting{readU32(input, "posting document"),
                          readU32(input, "posting frequency")};
      if (posting.document >= header.document_count ||
          posting.term_frequency == 0 ||
          (index != 0 && posting.document <= previous_document)) {
        throw std::runtime_error("BM25 posting value or order is invalid");
      }
      previous_document = posting.document;
      result.postings_.push_back(posting);
    }
  }
  if (input.peek() != std::char_traits<char>::eof()) {
    throw std::runtime_error("BM25 segment contains trailing bytes");
  }
  return result;
}

uint64_t Bm25Segment::residentBytesFromDisk(const std::string& path) {
  std::ifstream input(path, std::ios::binary);
  if (!input) {
    throw std::runtime_error("Cannot open BM25 segment: " + path);
  }
  return readHeader(input).resident_bytes;
}

resource::OwnerVector<Bm25SearchResult> Bm25Segment::search(
    const std::vector<std::string>& query_tokens,
    uint64_t limit,
    double k1,
    double b,
    const Bm25CorpusStats& corpus_stats, resource::OwnerMemoryResource& owner,
    const std::function<void()>& checkpoint) const {
  return searchRanked(query_tokens, limit, k1, b, corpus_stats, {}, owner, checkpoint);
}

Bm25PreparedQuery Bm25PreparedQuery::prepare(
    const std::vector<std::string>& query_tokens,
    double k1,
    double b,
    std::shared_ptr<const Bm25CorpusStats> corpus_stats,
    const std::function<void()>& checkpoint) {
  SearchCheckpoint work(checkpoint);
  work.check();
  requireScoringParameters(k1, b);
  if (!corpus_stats) {
    throw std::invalid_argument("BM25 prepared query requires retained corpus statistics");
  }
  Bm25PreparedQuery query;
  query.corpus_ = std::move(corpus_stats);
  query.document_count_ = query.corpus_->documentCount();
  query.total_document_length_ = query.corpus_->totalDocumentLength();
  query.average_length_ = query.document_count_ == 0 ? 0.0 : query.corpus_->averageDocumentLength();
  query.k1_ = k1;
  query.b_ = b;
  visitUniqueQueryTerms(query_tokens, [&](const std::string& term) {
    query.terms_.push_back(Term{term, std::nullopt});
  }, [&](size_t count) {
    query.terms_.reserve(count);
  }, work);
  work.check();
  return query;
}

resource::OwnerVector<Bm25SearchResult> Bm25Segment::searchPhysicalRows(
    const std::vector<std::string>& query_tokens,
    uint64_t limit,
    double k1,
    double b,
    const Bm25CorpusStats& corpus_stats,
    std::span<const uint64_t> row_positions, resource::OwnerMemoryResource& owner,
    const std::function<void()>& checkpoint) const {
  SearchCheckpoint work(checkpoint);
  return searchRanked(query_tokens, limit, k1, b, corpus_stats,
      physicalRankKeys(document_lengths_.size(), row_positions, owner, work), owner, checkpoint);
}

resource::OwnerVector<Bm25SearchResult> Bm25Segment::searchPhysicalRows(
    Bm25PreparedQuery& query,
    uint64_t limit,
    std::span<const uint64_t> row_positions, resource::OwnerMemoryResource& owner,
    const std::function<void()>& checkpoint) const {
  return searchPrepared<false>(query, limit, row_positions, {}, owner, checkpoint);
}

resource::OwnerVector<Bm25SearchResult> Bm25Segment::searchEligiblePhysicalRows(
    Bm25PreparedQuery& query,
    uint64_t limit,
    std::span<const uint64_t> row_positions,
    std::span<const uint8_t> document_eligibility, resource::OwnerMemoryResource& owner,
    const std::function<void()>& checkpoint) const {
  SearchCheckpoint work(checkpoint);
  work.check();
  if (document_eligibility.size() != document_lengths_.size()) {
    throw std::invalid_argument("BM25 eligibility count differs from document count");
  }
  bool all_eligible = true;
  for (size_t index = 0; index < document_eligibility.size(); ++index) {
    work.window(index);
    const auto membership = document_eligibility[index];
    if (membership > 1) throw std::invalid_argument("BM25 eligibility must contain only 0 or 1");
    all_eligible &= membership != 0;
  }
  if (all_eligible) return searchPrepared<false>(query, limit, row_positions, {}, owner, checkpoint);
  return searchPrepared<true>(query, limit, row_positions, document_eligibility, owner, checkpoint);
}

template <bool Filtered>
resource::OwnerVector<Bm25SearchResult> Bm25Segment::searchPrepared(
    Bm25PreparedQuery& query,
    uint64_t limit,
    std::span<const uint64_t> row_positions,
    std::span<const uint8_t> document_eligibility, resource::OwnerMemoryResource& owner,
    const std::function<void()>& checkpoint) const {
  if (!query.corpus_) {
    throw std::invalid_argument("BM25 prepared query has no retained corpus statistics");
  }
  SearchCheckpoint work(checkpoint);
  const auto keys = physicalRankKeys(document_lengths_.size(), row_positions, owner, work);
  return searchWithWeights<Filtered>(terms_, postings_, document_lengths_, total_document_length_,
      CorpusScoring{query.document_count_, query.total_document_length_,
          query.average_length_, query.k1_, query.b_},
      query.terms_.empty(), limit, keys, document_eligibility, owner, work,
      [&](auto append, auto reserve) {
        reserve(query.terms_.size());
        for (auto& term : query.terms_) {
          append(term.text, [&] {
            if (!term.weight) {
              // Only a segment containing this term requires the corpus
              // lookup. No absent-only query pays a full dictionary scan.
              const auto [df, idf] = corpusTermWeight(*query.corpus_, term.text);
              term.weight.emplace(Bm25PreparedQuery::TermWeight{df, idf});
            }
            return *term.weight;
          });
        }
      });
}

resource::OwnerVector<Bm25SearchResult> Bm25Segment::searchRanked(
    const std::vector<std::string>& query_tokens,
    uint64_t limit,
    double k1,
    double b,
    const Bm25CorpusStats& corpus_stats,
    std::span<const uint64_t> row_positions, resource::OwnerMemoryResource& owner,
    const std::function<void()>& checkpoint) const {
  // Retain lazy corpus lookup for one source object (including absent terms).
  SearchCheckpoint work(checkpoint);
  return searchWithWeights<false>(terms_, postings_, document_lengths_, total_document_length_,
      CorpusScoring{corpus_stats.documentCount(), corpus_stats.totalDocumentLength(),
          corpus_stats.documentCount() == 0 ? 0.0 : corpus_stats.averageDocumentLength(), k1, b},
      query_tokens.empty(), limit, row_positions, {}, owner, work,
      [&](auto append, auto reserve) {
        visitUniqueQueryTerms(query_tokens, [&](const std::string& term) {
          append(term, [&] { return corpusTermWeight(corpus_stats, term); });
        }, reserve, work);
      });
}

uint64_t Bm25Segment::documentCount() const {
  return document_lengths_.size();
}

uint64_t Bm25Segment::residentBytes() const {
  return resident_bytes_;
}

}  // namespace pangrova::text::bm25
