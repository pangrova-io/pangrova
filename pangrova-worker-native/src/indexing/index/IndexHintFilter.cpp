#include "indexing/index/IndexHintFilter.h"

#include <array>
#include <string_view>

#include <openssl/evp.h>
#include <openssl/sha.h>

#include "indexing/index/BTreeIndexReader.h"
#include "indexing/index/FileIndexFilter.h"
#include "indexing/index/MembershipIndexReader.h"
#include "engine/observability/PangrovaLog.h"
#include "pangrova/protocol/v2/connector.pb.h"
#include "engine/split/PathUtils.h"
#include "velox/common/file/File.h"
#include "velox/common/file/FileSystems.h"

namespace pangrova::index {

namespace {

namespace proto = pangrova::protocol::v2;
constexpr uint32_t kIndexMagic = 0x41455448;  // AETH
constexpr size_t kIndexHeaderBytes = 16;
constexpr size_t kIndexTrailerBytes = 4;
constexpr uint64_t kMaxIndexBytes = 50ULL * 1024 * 1024;

uint32_t readU32(const unsigned char* p) {
  return (static_cast<uint32_t>(p[0]) << 24) |
      (static_cast<uint32_t>(p[1]) << 16) |
      (static_cast<uint32_t>(p[2]) << 8) | p[3];
}

uint16_t readU16(const unsigned char* p) {
  return static_cast<uint16_t>((p[0] << 8) | p[1]);
}

uint32_t crc32(const unsigned char* bytes, size_t length) {
  uint32_t crc = 0xffffffffU;
  for (size_t i = 0; i < length; ++i) {
    crc ^= bytes[i];
    for (int bit = 0; bit < 8; ++bit) {
      crc = (crc >> 1) ^ (0xedb88320U & (0U - (crc & 1U)));
    }
  }
  return ~crc;
}

std::string readIndexArtifact(const proto::IndexEvalHintDetail& hint) {
  const auto length = hint.index_size_bytes();
  if (length < kIndexHeaderBytes + kIndexTrailerBytes || length > kMaxIndexBytes ||
      hint.index_sha256().size() != SHA256_DIGEST_LENGTH) {
    return {};
  }
  const auto path = split::normalizeToS3Uri(split::stripFilePrefix(hint.index_file_path()));
  auto fs = facebook::velox::filesystems::getFileSystem(path, nullptr);
  if (!fs) {
    return {};
  }
  auto file = fs->openFileForRead(path);
  if (file->size() != length) {
    return {};
  }
  std::string bytes(length, '\0');
  const auto read = file->pread(0, length, bytes.data());
  std::array<unsigned char, SHA256_DIGEST_LENGTH> sha256;
  unsigned int digestSize = 0;
  if (read.size() != length ||
      EVP_Digest(bytes.data(), bytes.size(), sha256.data(), &digestSize, EVP_sha256(), nullptr) != 1 ||
      digestSize != sha256.size() ||
      std::string_view(reinterpret_cast<const char*>(sha256.data()), digestSize) != hint.index_sha256()) {
    return {};
  }
  return bytes;
}

// IndexSerializer's v1 envelope: header, type-specific payload, CRC32.
// A future or corrupt artifact must never produce a negative pruning result.
// The caller owns the verified artifact through the synchronous pruning decision.
std::string_view indexPayload(std::string_view bytes, uint16_t expectedType) {
  if (bytes.size() < kIndexHeaderBytes + kIndexTrailerBytes) {
    return {};
  }
  const auto* raw = reinterpret_cast<const unsigned char*>(bytes.data());
  const auto payload = static_cast<size_t>(readU32(raw + 12));
  if (readU32(raw) != kIndexMagic || readU16(raw + 4) != 1 ||
      readU16(raw + 6) != expectedType || payload > bytes.size() - kIndexHeaderBytes - kIndexTrailerBytes ||
      bytes.size() != kIndexHeaderBytes + payload + kIndexTrailerBytes ||
      readU32(raw + kIndexHeaderBytes + payload) !=
          crc32(raw, kIndexHeaderBytes + payload)) {
    return {};
  }
  return bytes.substr(kIndexHeaderBytes, payload);
}

std::string_view bloomPayload(std::string_view bytes) {
  const auto payload = indexPayload(bytes, 3);
  if (payload.size() < 16) {
    return {};
  }
  const auto* value = reinterpret_cast<const unsigned char*>(payload.data());
  const auto bloomLength = static_cast<size_t>(readU32(value + 12));
  if (bloomLength == 0 || bloomLength != payload.size() - 16 ||
      readU32(value) != 8 ||
      readU32(value + 4) != 0 || readU32(value + 8) == 0) {
    return {};
  }
  return payload.substr(16, bloomLength);
}

// NGramBloomSerializer uses type 5 and adds the gram width before the
// length-prefixed SBBF. Reject inconsistent geometry even with a valid CRC.
bool ngramProvesAbsent(const proto::IndexPredicate& predicate,
                       std::string_view bytes) {
  if (!predicate.has_like_pattern()) return false;
  const auto payload = indexPayload(bytes, 5);
  constexpr size_t kHeader = 20;
  constexpr size_t kBloomHeader = 16;
  if (payload.size() < kHeader + kBloomHeader) return false;
  const auto* raw = reinterpret_cast<const unsigned char*>(payload.data());
  const size_t width = readU32(raw + 12);
  const auto bloom = payload.substr(kHeader);
  const auto blocks = readU32(raw + kHeader + 8);
  if (readU32(raw) != 8 || readU32(raw + 4) != 0 ||
      readU32(raw + 8) != uint64_t{blocks} * 256 ||
      readU32(raw + 16) != bloom.size() || width == 0 ||
      kBloomHeader + uint64_t{blocks} * 32 != bloom.size()) {
    return false;
  }

  // Java tokenizes UTF-16 after Locale.ROOT lowercasing. Only ASCII literal
  // spans have identical byte offsets and case mapping in this reader.
  std::string_view pattern = predicate.like_pattern().pattern();
  if (pattern.starts_with('%')) pattern.remove_prefix(1);
  if (pattern.ends_with('%')) pattern.remove_suffix(1);
  if (width > pattern.size() || pattern.size() > 4096) return false;
  std::string literal(pattern);
  for (auto& c : literal) {
    if (static_cast<unsigned char>(c) >= 128 || c == '%' || c == '_' || c == '\\') {
      return false;
    }
    if (c >= 'A' && c <= 'Z') c += 'a' - 'A';
  }
  // One missing required gram suffices. Bound the work for large literals.
  for (size_t i = 0; i + width <= literal.size() && i < 64; ++i) {
    if (!FileIndexFilter::mayContainValue(bloom, predicate.column(), literal.substr(i, width))) {
      return true;
    }
  }
  return false;
}

bool bloomProvesAbsent(const proto::IndexPredicate& predicate,
                      std::string_view bloom) {
  auto absent = [&](const proto::ComparableValue& value) {
    std::string key;
    return scalar::canonicalValue(value, key) && !key.empty() &&
        !FileIndexFilter::mayContainValue(bloom, predicate.column(), key);
  };
  if (predicate.has_equal_to()) {
    return absent(predicate.equal_to().value());
  }
  if (predicate.has_in_list() && predicate.in_list().values_size() > 0) {
    for (const auto& value : predicate.in_list().values()) {
      if (!absent(value)) {
        return false;
      }
    }
    return true;
  }
  return false;
}

}  // namespace

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

bool IndexHintFilter::shouldKeepTypedSplit(
    const std::vector<proto::IndexEvalHintDetail>* hints,
    const std::string& data_file_path,
    bool* evaluated) {
  if (evaluated) {
    *evaluated = false;
  }
  if (!hints) return true;
  for (const auto& hint : *hints) {
    if (hint.data_file_path() != data_file_path ||
        (hint.index_type() != "BLOOM_FILTER" && hint.index_type() != "BTREE" &&
         hint.index_type() != "NGRAM_BLOOM_FILTER" && hint.index_type() != "BITMAP" &&
         hint.index_type() != "HASH") ||
        hint.index_file_path().empty() || !hint.has_predicate()) {
      continue;
    }
    if (evaluated) {
      *evaluated = true;
    }
    try {
      const auto bytes = readIndexArtifact(hint);
      if (hint.index_type() == "BITMAP") {
        if (scalar::bitmapExcludes(indexPayload(bytes, 6), hint.predicate())) return false;
      } else if (hint.index_type() == "HASH") {
        if (scalar::hashExcludes(indexPayload(bytes, 7), hint.predicate())) return false;
      } else if (hint.index_type() == "NGRAM_BLOOM_FILTER") {
        if (ngramProvesAbsent(hint.predicate(), bytes)) return false;
      } else if (hint.index_type() == "BLOOM_FILTER") {
        const auto bloom = bloomPayload(bytes);
        if (bloom.empty()) {
          PANGROVA_LOG_WARN << "event=native_index_artifact_unavailable file="
                            << hint.index_file_path();
          continue;
        }
        if (bloomProvesAbsent(hint.predicate(), bloom)) {
          return false;
        }
      } else {
        const auto payload = indexPayload(bytes, 1);
        if (payload.empty()) {
          PANGROVA_LOG_WARN << "event=native_index_artifact_unavailable file="
                            << hint.index_file_path();
          continue;
        }
        if (BTreeIndexReader::evaluate(payload, hint.predicate())
            == BTreeIndexReader::Result::kProvenAbsent) {
          return false;
        }
      }
    } catch (const std::exception& failure) {
      PANGROVA_LOG_WARN << "event=native_index_artifact_read_failed file="
                        << hint.index_file_path() << " error=" << failure.what();
      // Index I/O is advisory. Any inaccessible artifact retains the split.
    }
  }
  return true;
}

}  // namespace pangrova::index
