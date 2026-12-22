// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "indexing/text/bm25/Bm25CorpusStats.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <limits>
#include <queue>
#include <stdexcept>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#include <utility>

#include "engine/resource/OwnerMemoryResource.h"

namespace pangrova::text::bm25 {
namespace {

constexpr uint64_t kMagic = 0x5047424D53544102ULL;
constexpr uint64_t kAnalyzerId = 1;
constexpr uint64_t kIndexStride = 256;
constexpr uint64_t kHeaderBytes = 8 * sizeof(uint64_t);
constexpr uint64_t kMaxTermBytes = 1ULL << 20;
constexpr size_t kMaxMergeFanIn = 64;
constexpr size_t kMergeStreamBufferBytes = 8192;
using OwnerString = std::basic_string<char, std::char_traits<char>, resource::OwnerAllocator<char>>;

struct Header final {
  uint64_t document_count{0};
  uint64_t total_document_length{0};
  uint64_t term_count{0};
  uint64_t index_offset{0};
  uint64_t block_count{0};
  uint64_t index_stride{0};
};

struct IndexEntry final {
  std::string_view first_term;
  uint64_t file_offset;
};

struct MappedTerm final {
  std::string_view term;
  uint64_t frequency;
};

uint64_t checkedAdd(uint64_t left, uint64_t right, const char* context) {
  if (right > std::numeric_limits<uint64_t>::max() - left) {
    throw std::runtime_error(std::string("BM25 statistics overflow: ") + context);
  }
  return left + right;
}

uint64_t expectedBlockCount(uint64_t term_count) {
  return term_count == 0 ? 0 : 1 + (term_count - 1) / kIndexStride;
}

void validateHeader(const Header& header) {
  if (header.document_count == 0 ||
      header.term_count > std::numeric_limits<uint32_t>::max() ||
      header.index_stride != kIndexStride ||
      header.block_count != expectedBlockCount(header.term_count) ||
      header.index_offset < kHeaderBytes) {
    throw std::runtime_error("BM25 statistics header is outside safe bounds");
  }
}

template <typename UInt>
void writeLittleEndian(std::ostream& output, UInt value) {
  std::array<char, sizeof(UInt)> bytes{};
  for (size_t index = 0; index < bytes.size(); ++index) {
    bytes[index] = static_cast<char>((value >> (index * 8)) & 0xff);
  }
  output.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
}

template <typename UInt>
UInt readLittleEndian(std::istream& input, const char* context) {
  std::array<char, sizeof(UInt)> bytes{};
  input.read(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  if (!input) {
    throw std::runtime_error(std::string("Truncated BM25 statistics: ") + context);
  }
  UInt value = 0;
  for (size_t index = 0; index < bytes.size(); ++index) {
    value |= static_cast<UInt>(static_cast<unsigned char>(bytes[index])) << (index * 8);
  }
  return value;
}

void writeU32(std::ostream& output, uint32_t value) {
  writeLittleEndian(output, value);
}

void writeU64(std::ostream& output, uint64_t value) {
  writeLittleEndian(output, value);
}

uint32_t readU32(std::istream& input, const char* context) {
  return readLittleEndian<uint32_t>(input, context);
}

uint64_t readU64(std::istream& input, const char* context) {
  return readLittleEndian<uint64_t>(input, context);
}

void writeHeader(
    std::ostream& output,
    uint64_t document_count,
    uint64_t total_document_length,
    uint64_t term_count,
    uint64_t index_offset,
    uint64_t block_count) {
  for (uint64_t value : {kMagic, kAnalyzerId, document_count,
                         total_document_length, term_count, index_offset,
                         block_count, kIndexStride}) {
    writeU64(output, value);
  }
}

Header readHeader(std::istream& input) {
  if (readU64(input, "magic") != kMagic ||
      readU64(input, "analyzer") != kAnalyzerId) {
    throw std::runtime_error("BM25 statistics format identity is invalid");
  }
  Header header{
      readU64(input, "document count"),
      readU64(input, "total document length"),
      readU64(input, "term count"),
      readU64(input, "index offset"),
      readU64(input, "block count"),
      readU64(input, "index stride")};
  validateHeader(header);
  return header;
}

uint64_t streamOffset(std::istream& input, const char* context) {
  const std::streampos position = input.tellg();
  if (position < 0) {
    throw std::runtime_error(std::string("Cannot locate BM25 statistics: ") + context);
  }
  return static_cast<uint64_t>(position);
}

uint64_t streamOffset(std::ostream& output, const char* context) {
  const std::streampos position = output.tellp();
  if (position < 0) {
    throw std::runtime_error(std::string("Cannot locate BM25 statistics: ") + context);
  }
  return static_cast<uint64_t>(position);
}

void writeTerm(
    std::ostream& output,
    std::string_view term,
    uint64_t frequency) {
  if (term.empty() || term.size() > kMaxTermBytes ||
      term.size() > std::numeric_limits<uint32_t>::max()) {
    throw std::runtime_error("BM25 statistics term exceeds safe bounds");
  }
  writeU32(output, static_cast<uint32_t>(term.size()));
  output.write(term.data(), static_cast<std::streamsize>(term.size()));
  writeU64(output, frequency);
}

void writeIndex(std::ostream& output, std::span<const IndexEntry> entries,
    const std::function<void()>& checkpoint) {
  for (const auto& entry : entries) {
    checkpoint();
    writeU32(output, static_cast<uint32_t>(entry.first_term.size()));
    output.write(
        entry.first_term.data(),
        static_cast<std::streamsize>(entry.first_term.size()));
    writeU64(output, entry.file_offset);
  }
}

void finalizeFile(
    std::ostream& output,
    uint64_t document_count,
    uint64_t total_document_length,
    uint64_t term_count,
    std::span<const IndexEntry> index, const std::function<void()>& checkpoint) {
  const uint64_t index_offset = streamOffset(output, "index offset");
  writeIndex(output, index, checkpoint);
  output.seekp(0, std::ios::beg);
  writeHeader(
      output, document_count, total_document_length, term_count,
      index_offset, index.size());
  output.flush();
  if (!output) {
    throw std::runtime_error("Cannot finish indexed BM25 statistics");
  }
}

class ShardReader final {
 public:
  ShardReader(const std::string& path, resource::OwnerMemoryResource& owner)
      : term_buffer_(kMergeStreamBufferBytes, &owner),
        index_buffer_(kMergeStreamBufferBytes, &owner),
        current_(&owner), next_(&owner) {
    // Independent sequential cursors validate the serialized sparse index as
    // each block starts. Retain no per-shard index proportional to vocabulary.
    input_.rdbuf()->pubsetbuf(term_buffer_.data(), term_buffer_.size());
    index_.rdbuf()->pubsetbuf(index_buffer_.data(), index_buffer_.size());
    input_.open(path, std::ios::binary);
    index_.open(path, std::ios::binary);
    if (!input_ || !index_) {
      throw std::runtime_error("Cannot open BM25 statistics shard: " + path);
    }
    header_ = readHeader(input_);
    if (header_.index_offset > static_cast<uint64_t>(std::numeric_limits<std::streamoff>::max())) {
      throw std::runtime_error("BM25 statistics sparse index offset is outside safe bounds");
    }
    index_.seekg(static_cast<std::streamoff>(header_.index_offset), std::ios::beg);
    if (!index_) {
      throw std::runtime_error("Cannot locate BM25 statistics sparse index");
    }
    advance();
  }

  const Header& header() const { return header_; }
  bool hasValue() const { return has_value_; }
  std::string_view term() const { return {current_.data(), current_.size()}; }
  uint64_t frequency() const { return frequency_; }

  void advance() {
    if (read_count_ == header_.term_count) {
      has_value_ = false;
      if (term_offset_ != header_.index_offset
          || streamOffset(input_, "term section") != term_offset_
          || index_.peek() != std::char_traits<char>::eof() || index_.bad()) {
        throw std::runtime_error("BM25 statistics sparse index or trailing bytes are invalid");
      }
      return;
    }
    // The term cursor only performs exact sequential reads. Derive the
    // current offset from those admitted bytes instead of seeking/telling
    // the buffered file stream for each vocabulary entry. The serialized
    // sparse index and actual final stream position independently verify it.
    const uint64_t offset = term_offset_;
    constexpr uint64_t fixed_bytes = sizeof(uint32_t) + sizeof(uint64_t);
    if (offset > header_.index_offset || header_.index_offset - offset <= fixed_bytes) {
      throw std::runtime_error("BM25 statistics term length is outside safe bounds");
    }
    const auto length = readU32(input_, "term length");
    if (length == 0 || length > kMaxTermBytes
        || static_cast<uint64_t>(length) > header_.index_offset - offset - fixed_bytes) {
      throw std::runtime_error("BM25 statistics term length is outside safe bounds");
    }
    next_.resize(length);
    input_.read(next_.data(), static_cast<std::streamsize>(length));
    frequency_ = readU64(input_, "document frequency");
    if (!input_ || (!current_.empty() && next_ <= current_)
        || frequency_ == 0 || frequency_ > header_.document_count) {
      throw std::runtime_error("BM25 statistics term entry is invalid");
    }
    current_.swap(next_);
    if (read_count_ % kIndexStride == 0) validateBlock(offset);
    term_offset_ = offset + fixed_bytes + length;
    ++read_count_;
    has_value_ = true;
  }

 private:
  void validateBlock(uint64_t expected_offset) {
    const uint32_t length = readU32(index_, "index term length");
    if (length != current_.size()) {
      throw std::runtime_error("BM25 statistics sparse index term is inconsistent");
    }
    // Compare in fixed chunks even for a long term, without another large
    // string allocation or retaining previous sparse-index blocks.
    std::array<char, 4096> buffer{};
    for (size_t consumed = 0; consumed < length;) {
      const auto count = std::min(buffer.size(), static_cast<size_t>(length) - consumed);
      index_.read(buffer.data(), static_cast<std::streamsize>(count));
      if (!index_ || std::memcmp(buffer.data(), current_.data() + consumed, count) != 0) {
        throw std::runtime_error("BM25 statistics sparse index is inconsistent");
      }
      consumed += count;
    }
    if (readU64(index_, "index file offset") != expected_offset) {
      throw std::runtime_error("BM25 statistics sparse index offset is inconsistent");
    }
  }

  // External buffers are owned for the entire lifetime of their streams.
  resource::OwnerVector<char> term_buffer_;
  resource::OwnerVector<char> index_buffer_;
  std::ifstream input_;
  std::ifstream index_;
  Header header_;
  OwnerString current_;
  OwnerString next_;
  uint64_t read_count_{0};
  uint64_t term_offset_{kHeaderBytes};
  uint64_t frequency_{0};
  bool has_value_{false};
};

uint64_t readMappedInteger(
    const uint8_t* data,
    size_t size,
    uint64_t& offset,
    size_t width,
    const char* context) {
  if (width > sizeof(uint64_t) || offset > size || width > size - offset) {
    throw std::runtime_error(std::string("Truncated BM25 statistics: ") + context);
  }
  uint64_t value = 0;
  for (size_t index = 0; index < width; ++index) {
    value |= static_cast<uint64_t>(data[offset + index]) << (index * 8);
  }
  offset += width;
  return value;
}

Header readMappedHeader(const uint8_t* data, size_t size) {
  uint64_t offset = 0;
  if (readMappedInteger(data, size, offset, 8, "magic") != kMagic ||
      readMappedInteger(data, size, offset, 8, "analyzer") != kAnalyzerId) {
    throw std::runtime_error("BM25 statistics format identity is invalid");
  }
  Header header{
      readMappedInteger(data, size, offset, 8, "document count"),
      readMappedInteger(data, size, offset, 8, "total document length"),
      readMappedInteger(data, size, offset, 8, "term count"),
      readMappedInteger(data, size, offset, 8, "index offset"),
      readMappedInteger(data, size, offset, 8, "block count"),
      readMappedInteger(data, size, offset, 8, "index stride")};
  validateHeader(header);
  if (header.index_offset > size) {
    throw std::runtime_error("BM25 statistics index lies outside its file");
  }
  return header;
}

MappedTerm readMappedTerm(
    const uint8_t* data,
    size_t limit,
    uint64_t& offset,
    uint64_t document_count) {
  const uint64_t length = readMappedInteger(
      data, limit, offset, 4, "term length");
  if (length == 0 || length > kMaxTermBytes ||
      offset > limit || length > limit - offset) {
    throw std::runtime_error("BM25 statistics term length is outside safe bounds");
  }
  const char* term_data = reinterpret_cast<const char*>(data + offset);
  std::string_view term(term_data, static_cast<size_t>(length));
  offset += length;
  const uint64_t frequency = readMappedInteger(
      data, limit, offset, 8, "document frequency");
  if (frequency == 0 || frequency > document_count) {
    throw std::runtime_error("BM25 statistics document frequency is invalid");
  }
  return MappedTerm{term, frequency};
}

uint64_t sparseResidentBase(const Header& header, size_t entry_bytes, uint64_t limit) {
  if (header.block_count > std::numeric_limits<uint64_t>::max() / entry_bytes) {
    throw std::runtime_error("BM25 sparse index size overflows");
  }
  const uint64_t resident = checkedAdd(sizeof(Bm25CorpusStats),
      header.block_count * entry_bytes, "sparse index entries");
  if (resident > limit || header.block_count > std::numeric_limits<size_t>::max()) {
    throw std::runtime_error("BM25 corpus statistics exceed memory reservation");
  }
  return resident;
}

// Both the pre-admission sizing pass and the admitted load validate the exact
// immutable body and serialized sparse index. Only the latter owns block keys.
template <typename BlockConsumer>
uint64_t inspectMappedCorpus(const uint8_t* data, size_t size, const Header& header,
    uint64_t resident, uint64_t limit, BlockConsumer&& acceptBlock) {
  uint64_t term_offset = kHeaderBytes;
  uint64_t index_offset = header.index_offset;
  uint64_t blocks = 0;
  std::string_view previous;
  for (uint64_t ordinal = 0; ordinal < header.term_count; ++ordinal) {
    const uint64_t entry_offset = term_offset;
    const auto entry = readMappedTerm(data, header.index_offset, term_offset,
        header.document_count);
    if (!previous.empty() && entry.term <= previous) {
      throw std::runtime_error("BM25 statistics terms are not strictly ordered");
    }
    if (ordinal % kIndexStride == 0) {
      resident = checkedAdd(resident, entry.term.size(), "sparse index term");
      if (resident > limit) {
        throw std::runtime_error("BM25 corpus statistics exceed memory reservation");
      }
      const uint64_t length = readMappedInteger(
          data, size, index_offset, 4, "index term length");
      if (length == 0 || length > kMaxTermBytes ||
          index_offset > size || length > size - index_offset) {
        throw std::runtime_error("BM25 statistics sparse index term is invalid");
      }
      std::string_view indexed_term(
          reinterpret_cast<const char*>(data + index_offset), static_cast<size_t>(length));
      index_offset += length;
      const uint64_t file_offset = readMappedInteger(
          data, size, index_offset, 8, "index file offset");
      if (indexed_term != entry.term || file_offset != entry_offset) {
        throw std::runtime_error("BM25 statistics sparse index is inconsistent");
      }
      acceptBlock(entry.term, entry_offset, ordinal);
      ++blocks;
    }
    previous = entry.term;
  }
  if (term_offset != header.index_offset || blocks != header.block_count) {
    throw std::runtime_error("BM25 statistics term section is inconsistent");
  }
  if (index_offset != size) {
    throw std::runtime_error("BM25 corpus statistics contain trailing bytes");
  }
  return resident;
}

std::runtime_error systemFailure(const std::string& action) {
  return std::runtime_error(action + ": " + std::strerror(errno));
}

}  // namespace

void Bm25CorpusStats::writeShard(
    const std::string& path,
    uint64_t document_count,
    uint64_t total_document_length,
    std::vector<std::pair<std::string, uint64_t>> document_frequencies) {
  if (document_count == 0 ||
      document_frequencies.size() > std::numeric_limits<uint32_t>::max()) {
    throw std::invalid_argument("BM25 statistics shard is outside safe bounds");
  }
  std::sort(document_frequencies.begin(), document_frequencies.end());
  auto& owner = resource::standaloneHeapResource();
  resource::OwnerVector<std::pair<std::string_view, uint64_t>> views(&owner);
  views.reserve(document_frequencies.size());
  for (const auto& [term, frequency] : document_frequencies) views.emplace_back(term, frequency);
  writeSortedShard(path, document_count, total_document_length, views, owner, [] {});
}

void Bm25CorpusStats::writeSortedShard(const std::string& path, uint64_t document_count,
    uint64_t total_document_length,
    std::span<const std::pair<std::string_view, uint64_t>> document_frequencies,
    resource::OwnerMemoryResource& owner, const std::function<void()>& checkpoint) {
  if (document_count == 0 ||
      document_frequencies.size() > std::numeric_limits<uint32_t>::max()) {
    throw std::invalid_argument("BM25 statistics shard is outside safe bounds");
  }
  checkpoint();
  resource::OwnerVector<char> stream_buffer(kMergeStreamBufferBytes, &owner);
  std::ofstream output;
  output.rdbuf()->pubsetbuf(stream_buffer.data(), stream_buffer.size());
  output.open(path, std::ios::binary | std::ios::trunc);
  if (!output) {
    throw std::runtime_error("Cannot create BM25 statistics shard: " + path);
  }
  writeHeader(output, document_count, total_document_length,
              document_frequencies.size(), 0, 0);
  resource::OwnerVector<IndexEntry> index(&owner);
  index.reserve(expectedBlockCount(document_frequencies.size()));
  std::string_view previous;
  uint64_t ordinal = 0;
  for (const auto& [term, frequency] : document_frequencies) {
    if ((ordinal % 4096) == 0) checkpoint();
    if ((!previous.empty() && term <= previous) || frequency == 0 ||
        frequency > document_count) {
      throw std::invalid_argument("BM25 statistics shard contains an invalid term");
    }
    if (ordinal % kIndexStride == 0) {
      index.push_back(IndexEntry{term, streamOffset(output, "term entry")});
    }
    writeTerm(output, term, frequency);
    previous = term;
    ++ordinal;
  }
  finalizeFile(
      output, document_count, total_document_length,
      document_frequencies.size(), index, checkpoint);
  output.close();
  if (!output) {
    throw std::runtime_error("Cannot close indexed BM25 statistics");
  }
  checkpoint();
}

void Bm25CorpusStats::mergeSortedShards(
    const std::vector<std::string>& input_paths,
    const std::string& output_path) {
  // Standalone component callers use the same implementation. Native task
  // adapters supply their existing owner, grants and cancellation checkpoint.
  mergeSortedShards(input_paths, output_path, resource::standaloneHeapResource(),
      std::numeric_limits<uint64_t>::max(), [] {});
}

void Bm25CorpusStats::mergeSortedShards(
    const std::vector<std::string>& input_paths,
    const std::string& output_path,
    resource::OwnerMemoryResource& owner,
    uint64_t max_output_bytes,
    const std::function<void()>& checkpoint) {
  max_output_bytes = std::min(max_output_bytes,
      static_cast<uint64_t>(std::numeric_limits<std::streamoff>::max()));
  if (input_paths.empty() || input_paths.size() > kMaxMergeFanIn || !checkpoint
      || max_output_bytes < kHeaderBytes) {
    throw std::invalid_argument("BM25 statistics merge requires bounded fan-in, output and checkpoint");
  }
  checkpoint();
  resource::OwnerVector<ShardReader> readers(&owner);
  readers.reserve(input_paths.size());
  uint64_t document_count = 0;
  uint64_t total_document_length = 0;
  for (const auto& path : input_paths) {
    checkpoint();
    auto& reader = readers.emplace_back(path, owner);
    document_count = checkedAdd(document_count, reader.header().document_count, "document count");
    total_document_length = checkedAdd(total_document_length, reader.header().total_document_length,
        "document length");
  }

  // Queue ordinals rather than copying every input term. The popped reader
  // is the only reader advanced; all queued keys are immutable until popped.
  const auto later = [&](size_t left, size_t right) {
    const auto first = readers[left].term();
    const auto second = readers[right].term();
    return first > second || (first == second && left > right);
  };
  resource::OwnerVector<size_t> pending(&owner);
  pending.reserve(readers.size());
  std::priority_queue<size_t, resource::OwnerVector<size_t>, decltype(later)> queue(
      later, std::move(pending));
  for (size_t index = 0; index < readers.size(); ++index) {
    if (readers[index].hasValue()) queue.push(index);
  }
  resource::OwnerVector<char> output_buffer(kMergeStreamBufferBytes, &owner);
  std::ofstream output;
  output.rdbuf()->pubsetbuf(output_buffer.data(), output_buffer.size());
  output.open(output_path, std::ios::binary | std::ios::trunc);
  if (!output) {
    throw std::runtime_error("Cannot create merged BM25 statistics: " + output_path);
  }
  writeHeader(output, document_count, total_document_length, 0, 0, 0);
  uint64_t term_count = 0;
  uint64_t body_bytes = kHeaderBytes;
  uint64_t index_bytes = 0;
  OwnerString term(&owner);
  while (!queue.empty()) {
    checkpoint();
    const auto first = readers[queue.top()].term();
    term.assign(first.data(), first.size());
    const std::string_view word(term.data(), term.size());
    uint64_t frequency = 0;
    while (!queue.empty() && readers[queue.top()].term() == word) {
      checkpoint();
      const size_t reader_index = queue.top();
      queue.pop();
      frequency = checkedAdd(frequency, readers[reader_index].frequency(), "document frequency");
      readers[reader_index].advance();
      if (readers[reader_index].hasValue()) queue.push(reader_index);
    }
    if (frequency > document_count || term_count == std::numeric_limits<uint32_t>::max()) {
      throw std::runtime_error("Merged BM25 statistics exceed the corpus or vocabulary bound");
    }
    const uint64_t entry_bytes = sizeof(uint32_t) + word.size() + sizeof(uint64_t);
    const auto next_body_bytes = checkedAdd(body_bytes, entry_bytes, "term output bytes");
    const auto next_index_bytes = term_count % kIndexStride == 0
        ? checkedAdd(index_bytes, entry_bytes, "sparse index output bytes") : index_bytes;
    // Reserve the final index byte contribution as soon as its block enters
    // the output, not after writing the body or uploading an oversized file.
    if (next_body_bytes > max_output_bytes || next_index_bytes > max_output_bytes - next_body_bytes) {
      throw std::runtime_error("Merged BM25 statistics exceed their output byte grant");
    }
    writeTerm(output, word, frequency);
    if (!output) throw std::runtime_error("Cannot write merged BM25 statistics");
    body_bytes = next_body_bytes;
    index_bytes = next_index_bytes;
    ++term_count;
  }
  output.flush();
  if (!output || streamOffset(output, "merged term section") != body_bytes) {
    throw std::runtime_error("Cannot finish merged BM25 statistics term section");
  }

  // The complete term section is already in caller-owned scratch. Replay it
  // sequentially to append exactly the original v2 sparse-index bytes.
  // Non-block terms are skipped from the buffered stream. This uses no
  // vocabulary-sized vector, map, temporary sidecar or extra spill file.
  readers.clear();
  checkpoint();
  resource::OwnerVector<char> replay_buffer(kMergeStreamBufferBytes, &owner);
  std::ifstream replay;
  replay.rdbuf()->pubsetbuf(replay_buffer.data(), replay_buffer.size());
  replay.open(output_path, std::ios::binary);
  replay.seekg(kHeaderBytes, std::ios::beg);
  if (!replay) throw std::runtime_error("Cannot replay merged BM25 statistics");
  uint64_t offset = kHeaderBytes;
  for (uint64_t ordinal = 0; ordinal < term_count; ++ordinal) {
    checkpoint();
    const auto length = readU32(replay, "replayed term length");
    if (length == 0 || length > kMaxTermBytes || offset > body_bytes
        || 12 + static_cast<uint64_t>(length) > body_bytes - offset) {
      throw std::runtime_error("Merged BM25 statistics replay term is invalid");
    }
    if (ordinal % kIndexStride == 0) {
      term.resize(length);
      replay.read(term.data(), static_cast<std::streamsize>(length));
      writeU32(output, length);
      output.write(term.data(), static_cast<std::streamsize>(length));
      writeU64(output, offset);
    } else {
      replay.ignore(static_cast<std::streamsize>(length));
    }
    const auto frequency = readU64(replay, "replayed frequency");
    if (!replay || !output || frequency == 0 || frequency > document_count) {
      throw std::runtime_error("Cannot replay merged BM25 statistics term");
    }
    offset += 12 + static_cast<uint64_t>(length);
  }
  if (offset != body_bytes || streamOffset(replay, "merged replay end") != body_bytes
      || streamOffset(output, "merged index end") != body_bytes + index_bytes) {
    throw std::runtime_error("Merged BM25 statistics output accounting is inconsistent");
  }
  checkpoint();
  output.seekp(0, std::ios::beg);
  writeHeader(output, document_count, total_document_length, term_count, body_bytes,
      expectedBlockCount(term_count));
  output.close();
  if (!output) throw std::runtime_error("Cannot finish merged BM25 statistics");
  checkpoint();
}

Bm25CorpusStats Bm25CorpusStats::mapFile(const std::string& path) {
  const int descriptor = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
  if (descriptor < 0) {
    throw systemFailure("Cannot open BM25 corpus statistics");
  }
  struct stat status {};
  if (::fstat(descriptor, &status) != 0 || status.st_size <= 0 ||
      static_cast<uint64_t>(status.st_size) >
          std::numeric_limits<size_t>::max()) {
    const int saved_errno = errno;
    ::close(descriptor);
    errno = saved_errno;
    throw systemFailure("Cannot size BM25 corpus statistics");
  }
  const size_t size = static_cast<size_t>(status.st_size);
  void* mapping = ::mmap(nullptr, size, PROT_READ, MAP_PRIVATE, descriptor, 0);
  if (mapping == MAP_FAILED) {
    const int saved_errno = errno;
    ::close(descriptor);
    errno = saved_errno;
    throw systemFailure("Cannot map BM25 corpus statistics");
  }

  Bm25CorpusStats result;
  result.file_descriptor_ = descriptor;
  result.mapped_data_ = static_cast<const uint8_t*>(mapping);
  result.mapped_size_ = size;
  return result;
}

Bm25CorpusStats Bm25CorpusStats::load(
    const std::string& path,
    uint64_t max_resident_bytes) {
  auto result = mapFile(path);
  const Header header = readMappedHeader(result.mapped_data_, result.mapped_size_);
  const uint64_t base = sparseResidentBase(header, sizeof(BlockEntry), max_resident_bytes);
  result.blocks_.reserve(static_cast<size_t>(header.block_count));
  result.resident_bytes_ = inspectMappedCorpus(result.mapped_data_, result.mapped_size_,
      header, base, max_resident_bytes, [&](std::string_view term, uint64_t offset, uint64_t ordinal) {
        result.blocks_.push_back(BlockEntry{std::string(term), offset, ordinal});
      });
  result.document_count_ = header.document_count;
  result.total_document_length_ = header.total_document_length;
  result.term_count_ = header.term_count;
  ::madvise(const_cast<uint8_t*>(result.mapped_data_), result.mapped_size_, MADV_RANDOM);
  return result;
}

uint64_t Bm25CorpusStats::documentCountFromDisk(const std::string& path) {
  std::ifstream input(path, std::ios::binary);
  if (!input) {
    throw std::runtime_error("Cannot open BM25 corpus statistics: " + path);
  }
  return readHeader(input).document_count;
}

uint64_t Bm25CorpusStats::residentBytesFromDisk(const std::string& path) {
  // ParsedArtifactCache has not yet reserved the payload's memory at this point.
  // Validate and size the same file without allocating the sparse block vector
  // or its copied terms. The admitted load builds that payload separately.
  auto mapped = mapFile(path);
  const Header header = readMappedHeader(mapped.mapped_data_, mapped.mapped_size_);
  constexpr uint64_t limit = std::numeric_limits<uint64_t>::max();
  const uint64_t base = sparseResidentBase(header, sizeof(BlockEntry), limit);
  return inspectMappedCorpus(mapped.mapped_data_, mapped.mapped_size_, header, base, limit,
      [](std::string_view, uint64_t, uint64_t) {});
}

Bm25CorpusStats::~Bm25CorpusStats() {
  release();
}

Bm25CorpusStats::Bm25CorpusStats(Bm25CorpusStats&& other) noexcept {
  *this = std::move(other);
}

Bm25CorpusStats& Bm25CorpusStats::operator=(Bm25CorpusStats&& other) noexcept {
  if (this == &other) {
    return *this;
  }
  release();
  document_count_ = other.document_count_;
  total_document_length_ = other.total_document_length_;
  term_count_ = other.term_count_;
  resident_bytes_ = other.resident_bytes_;
  file_descriptor_ = other.file_descriptor_;
  mapped_data_ = other.mapped_data_;
  mapped_size_ = other.mapped_size_;
  blocks_ = std::move(other.blocks_);
  other.document_count_ = 0;
  other.total_document_length_ = 0;
  other.term_count_ = 0;
  other.resident_bytes_ = 0;
  other.file_descriptor_ = -1;
  other.mapped_data_ = nullptr;
  other.mapped_size_ = 0;
  return *this;
}

void Bm25CorpusStats::release() noexcept {
  if (mapped_data_ != nullptr && mapped_size_ > 0) {
    ::munmap(const_cast<uint8_t*>(mapped_data_), mapped_size_);
  }
  if (file_descriptor_ >= 0) {
    ::close(file_descriptor_);
  }
  mapped_data_ = nullptr;
  mapped_size_ = 0;
  file_descriptor_ = -1;
}

uint64_t Bm25CorpusStats::documentCount() const {
  return document_count_;
}

uint64_t Bm25CorpusStats::totalDocumentLength() const {
  return total_document_length_;
}

double Bm25CorpusStats::averageDocumentLength() const {
  return static_cast<double>(total_document_length_) /
      static_cast<double>(document_count_);
}

uint64_t Bm25CorpusStats::documentFrequency(std::string_view term) const {
  if (term.empty() || blocks_.empty() || mapped_data_ == nullptr) {
    return 0;
  }
  auto upper = std::upper_bound(
      blocks_.begin(), blocks_.end(), term,
      [](std::string_view value, const BlockEntry& block) {
        return value < block.first_term;
      });
  if (upper == blocks_.begin()) {
    return 0;
  }
  --upper;
  uint64_t offset = upper->file_offset;
  const uint64_t terms_in_block = std::min(
      kIndexStride, term_count_ - upper->first_term_ordinal);
  for (uint64_t ordinal = 0; ordinal < terms_in_block; ++ordinal) {
    MappedTerm entry = readMappedTerm(
        mapped_data_, mapped_size_, offset, document_count_);
    if (entry.term == term) {
      return entry.frequency;
    }
    if (entry.term > term) {
      return 0;
    }
  }
  return 0;
}

uint64_t Bm25CorpusStats::residentBytes() const {
  return resident_bytes_;
}

}  // namespace pangrova::text::bm25
