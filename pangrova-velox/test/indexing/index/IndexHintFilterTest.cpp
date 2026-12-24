#include <gtest/gtest.h>
#include <openssl/sha.h>

#include <filesystem>
#include <fstream>
#include <unistd.h>

#include "indexing/index/IndexHintFilter.h"
#include "pangrova/protocol/v2/connector.pb.h"
#include "velox/common/file/FileSystems.h"

namespace pangrova::index {
namespace {

void appendU32(std::string& bytes, uint32_t value) {
  for (int shift = 24; shift >= 0; shift -= 8) {
    bytes.push_back(static_cast<char>(value >> shift));
  }
}

uint32_t artifactCrc32(const std::string& bytes) {
  uint32_t crc = 0xffffffffU;
  for (unsigned char byte : bytes) {
    crc ^= byte;
    for (int bit = 0; bit < 8; ++bit) {
      crc = (crc >> 1) ^ (0xedb88320U & (0U - (crc & 1U)));
    }
  }
  return ~crc;
}

void appendI64(std::string& bytes, int64_t value) {
  appendU32(bytes, static_cast<uint32_t>(static_cast<uint64_t>(value) >> 32));
  appendU32(bytes, static_cast<uint32_t>(value));
}

std::string indexArtifact(const std::string& payload, uint16_t type) {
  std::string artifact;
  appendU32(artifact, 0x41455448);  // IndexSerializer AETH
  artifact.push_back(0);
  artifact.push_back(1);  // version 1
  artifact.push_back(static_cast<char>(type >> 8));
  artifact.push_back(static_cast<char>(type));
  appendU32(artifact, 0);
  appendU32(artifact, payload.size());
  artifact += payload;
  appendU32(artifact, artifactCrc32(artifact));
  return artifact;
}

std::string bloomArtifact(const std::string& bloom) {
  std::string payload;
  appendU32(payload, 8);  // BloomFilterIndexData.numHashFunctions
  appendU32(payload, 0);
  appendU32(payload, 256);  // numBits
  appendU32(payload, bloom.size());
  payload += bloom;

  return indexArtifact(payload, 3);
}

std::string emptyBloomArtifact() {
  std::string bloom;
  appendU32(bloom, 0x53424246);  // SBBF
  appendU32(bloom, 1);
  appendU32(bloom, 1);
  appendU32(bloom, 0);
  bloom.append(32, '\0');
  return bloomArtifact(bloom);
}

std::string int64BTreeArtifact() {
  auto appendKey = [](std::string& bytes, int64_t value) {
    bytes.push_back(3);
    appendI64(bytes, value);
  };
  std::string payload;
  payload.push_back(0);
  appendU32(payload, 1);
  appendU32(payload, 2);
  appendKey(payload, 1);
  appendKey(payload, 3);
  appendKey(payload, 1);
  appendKey(payload, 3);
  return indexArtifact(payload, 1);
}

std::string fromHex(const std::string& hex) {
  std::string bytes;
  bytes.reserve(hex.size() / 2);
  for (size_t i = 0; i < hex.size(); i += 2) {
    bytes.push_back(static_cast<char>(std::stoi(hex.substr(i, 2), nullptr, 16)));
  }
  return bytes;
}

void bindPublishedArtifact(pangrova::protocol::v2::IndexEvalHintDetail* hint,
                           const std::string& bytes) {
  unsigned char digest[SHA256_DIGEST_LENGTH];
  SHA256(reinterpret_cast<const unsigned char*>(bytes.data()), bytes.size(), digest);
  hint->set_index_size_bytes(bytes.size());
  hint->set_index_sha256(digest, sizeof(digest));
}

TEST(IndexHintFilterTest, PublishedJavaSpatialTreePrunesOnlyProvenDisjointBoxes) {
  facebook::velox::filesystems::registerLocalFileSystem();
  // RTreeBuilder and RTreeSerializer: eight (0, 0) and eight (100, 100)
  // points. The root intersects [40, 60] in both axes, but neither leaf does.
  const auto spatial = fromHex(
      "000000020000000300000000020000000000000000000000"
      "000000000040590000000000004059000000000000000000"
      "020000000100000002010000000200000000000000000000"
      "000000000000000000000000000000000000000000000000"
      "000001000000024059000000000000405900000000000040"
      "59000000000000405900000000000000000000");
  auto path = std::filesystem::temp_directory_path() /
      ("pangrova-index-spatial-hint-" + std::to_string(::getpid()) + ".idx");
  std::vector<protocol::v2::IndexEvalHintDetail> hints(1);
  auto* hint = &hints.front();
  hint->set_index_type("R_TREE");
  hint->set_index_file_path(path.string());
  hint->set_data_file_path("/data/points.parquet");
  hint->mutable_predicate()->set_column("x");
  auto* box = hint->mutable_predicate()->mutable_spatial_query();
  box->set_op("INTERSECTS");
  box->set_min_x(40.0);
  box->set_min_y(40.0);
  box->set_max_x(60.0);
  box->set_max_y(60.0);
  auto publish = [&](const std::string& payload) {
    const auto artifact = indexArtifact(payload, 9);
    std::ofstream out(path, std::ios::binary);
    out.write(artifact.data(), artifact.size());
    bindPublishedArtifact(hint, artifact);
  };

  bool evaluated = false;
  publish(spatial);
  EXPECT_FALSE(IndexHintFilter::shouldKeepTypedSplit(&hints, "/data/points.parquet", &evaluated));
  EXPECT_TRUE(evaluated);
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(&hints, "/data/other.parquet", &evaluated));
  EXPECT_FALSE(evaluated);

  box->set_max_x(100.0);
  box->set_max_y(100.0);
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(&hints, "/data/points.parquet", &evaluated));
  box->set_op("CONTAINS");
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(&hints, "/data/points.parquet", &evaluated));
  EXPECT_FALSE(evaluated);

  // The same real writer puts (0, 0) and (100, 100) into one leaf.
  // The whole leaf is not within the query, but one original point can match.
  const auto mixedLeaf = fromHex(
      "000000010000000101000000020000000000000000000000"
      "00000000004059000000000000405900000000000000000000");
  publish(mixedLeaf);
  box->set_op("INTERSECTS");
  box->set_min_x(0.0);
  box->set_min_y(0.0);
  box->set_max_x(1.0);
  box->set_max_y(1.0);
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(&hints, "/data/points.parquet", &evaluated));
  publish(std::string(8, '\0'));
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(&hints, "/data/points.parquet", &evaluated));

  box->set_min_x(40.0);
  box->set_min_y(40.0);
  box->set_max_x(60.0);
  box->set_max_y(60.0);
  // Verify the payload gate independently of the outer envelope and checksum.
  publish(spatial.substr(0, spatial.size() - 1));
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(&hints, "/data/points.parquet", &evaluated));
  std::filesystem::remove(path);
}

TEST(IndexHintFilterTest, JavaStringBloomFixtureKeepsInsertedValues) {
  facebook::velox::filesystems::registerLocalFileSystem();
  // Produced by Java SplitBlockBloomFilter.builder(1, 0.01)
  //     .put("ACTIVE").put("X").build().toByteArray().
  const auto bloom = fromHex(
      "53424246000000010000000100000002"
      "40000100008000400080001000009000"
      "0000c000020000402800000010004000");
  auto path = std::filesystem::temp_directory_path() /
      ("pangrova-index-string-hint-" + std::to_string(::getpid()) + ".idx");
  const auto artifact = bloomArtifact(bloom);
  { std::ofstream out(path, std::ios::binary); out.write(artifact.data(), artifact.size()); }

  std::vector<protocol::v2::IndexEvalHintDetail> hints(1);
  auto* hint = &hints.front();
  hint->set_index_type("BLOOM_FILTER");
  bindPublishedArtifact(hint, artifact);
  hint->set_index_file_path(path.string());
  hint->set_data_file_path("/data/file.parquet");
  hint->mutable_predicate()->set_column("status");
  auto* value = hint->mutable_predicate()->mutable_equal_to()->mutable_value();
  value->set_string_value("ACTIVE");
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(
      &hints, "/data/file.parquet"));
  value->set_string_value("X");
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(
      &hints, "/data/file.parquet"));
  value->set_string_value("INACTIVE");
  EXPECT_FALSE(IndexHintFilter::shouldKeepTypedSplit(
      &hints, "/data/file.parquet"));

  // A same-length, CRC-valid Bloom that omits ACTIVE would discard matching rows.
  value->set_string_value("ACTIVE");
  const auto replacement = emptyBloomArtifact();
  ASSERT_EQ(replacement.size(), artifact.size());
  { std::ofstream out(path, std::ios::binary);
    out.write(replacement.data(), replacement.size()); }
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(
      &hints, "/data/file.parquet"));
  bindPublishedArtifact(hint, replacement);
  EXPECT_FALSE(IndexHintFilter::shouldKeepTypedSplit(
      &hints, "/data/file.parquet"));

  // An unknown SBBF version must never become a negative proof.
  auto future_bloom = bloom;
  future_bloom[7] = 2;
  const auto future_artifact = bloomArtifact(future_bloom);
  bindPublishedArtifact(hint, future_artifact);
  { std::ofstream out(path, std::ios::binary);
    out.write(future_artifact.data(), future_artifact.size()); }
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(
      &hints, "/data/file.parquet"));
  std::filesystem::remove(path);
}

TEST(IndexHintFilterTest, JavaNgramsRequireAnAuthenticatedPositiveLikeLiteral) {
  facebook::velox::filesystems::registerLocalFileSystem();
  auto path = std::filesystem::temp_directory_path() /
      ("pangrova-ngram-hint-" + std::to_string(::getpid()) + ".idx");
  // Java SplitBlockBloomFilter.builder(1, 0.01).put("abc").put("bcd").
  auto bloom = fromHex(
      "53424246000000010000000100000002"
      "00009000100008000004020000800040"
      "02080000000400020000101000200400");
  std::vector<protocol::v2::IndexEvalHintDetail> hints(1);
  auto* hint = &hints.front();
  hint->set_index_type("NGRAM_BLOOM_FILTER");
  hint->set_index_file_path(path.string());
  hint->set_data_file_path("/docs.parquet");
  hint->mutable_predicate()->set_column("message");
  auto publish = [&](uint32_t width, uint32_t bits, uint16_t type) {
    std::string payload;
    appendU32(payload, 8);
    appendI64(payload, bits);
    appendU32(payload, width);
    appendU32(payload, bloom.size());
    auto artifact = indexArtifact(payload + bloom, type);
    bindPublishedArtifact(hint, artifact);
    std::ofstream(path, std::ios::binary).write(artifact.data(), artifact.size());
  };
  auto keep = [&](const std::string& pattern) {
    hint->mutable_predicate()->mutable_like_pattern()->set_pattern(pattern);
    return IndexHintFilter::shouldKeepTypedSplit(&hints, "/docs.parquet");
  };
  publish(3, 256, 5);
  for (const auto* pattern : {"%aBCd%", "abc%", "%bcd", "ab", "%", "%ab_d%", "%abc%xyz%", "éxyz", "a\\xyz"}) {
    EXPECT_TRUE(keep(pattern)) << pattern;
  }
  EXPECT_FALSE(keep("%abcx%")); // The first gram exists, the second does not.
  EXPECT_FALSE(keep("xyz%"));
  hint->mutable_predicate()->mutable_equal_to()->mutable_value()->set_string_value("xyz");
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(&hints, "/docs.parquet"));
  hint->clear_index_sha256();
  EXPECT_TRUE(keep("xyz"));
  publish(0, 256, 5);
  EXPECT_TRUE(keep("xyz"));
  publish(3, 512, 5);
  EXPECT_TRUE(keep("xyz"));
  publish(3, 256, 3);
  EXPECT_TRUE(keep("xyz"));
  bloom[7] = 2;
  publish(3, 256, 5);
  EXPECT_TRUE(keep("xyz"));
  std::filesystem::remove(path);
}

TEST(IndexHintFilterTest, CompleteJavaDictionariesExcludeOnlyAbsentKeys) {
  facebook::velox::filesystems::registerLocalFileSystem();
  auto path = std::filesystem::temp_directory_path() /
      ("pangrova-dictionary-" + std::to_string(::getpid()) + ".idx");
  // Serialized by BitmapSerializer and HashSerializer after building one row ("lion").
  const auto bitmap = fromHex(
      "00000000010100046c696f6e0000001a4152424d000000013a30000001000000"
      "00000000100000000000");
  const auto hash = fromHex(
      "0000000100000010000000900000000000000000000000000000000000000000"
      "0000000000000000000000000000000000000000000000000000000000000000"
      "0000000000000000000000018bcf4f3e748850af000000000000000000000000"
      "0000000000000000000000000000000000000000000000000000000000000000"
      "00000000000000000000000000000000000000000000000000000000");
  std::vector<protocol::v2::IndexEvalHintDetail> hints(1);
  auto* hint = &hints.front();
  hint->set_index_file_path(path.string());
  hint->set_data_file_path("/words.parquet");
  auto* predicate = hint->mutable_predicate();
  predicate->set_column("word");
  auto publish = [&](uint16_t type, const std::string& payload) {
    hint->set_index_type(type == 6 ? "BITMAP" : "HASH");
    const auto artifact = indexArtifact(payload, type);
    bindPublishedArtifact(hint, artifact);
    std::ofstream(path, std::ios::binary).write(artifact.data(), artifact.size());
  };
  auto keep = [&] {
    return IndexHintFilter::shouldKeepTypedSplit(&hints, "/words.parquet");
  };
  for (uint16_t type : {6, 7}) {
    const auto& payload = type == 6 ? bitmap : hash;
    publish(type, payload);
    auto* value = predicate->mutable_equal_to()->mutable_value();
    value->set_string_value("lion");
    EXPECT_TRUE(keep());
    value->set_string_value("cat");
    EXPECT_FALSE(keep());
    auto* keys = predicate->mutable_in_list();
    keys->add_values()->set_string_value("cat");
    EXPECT_FALSE(keep());
    keys->add_values()->set_string_value("lion");
    EXPECT_TRUE(keep());
    predicate->mutable_equal_to()->mutable_value()->set_double_value(3.5);
    EXPECT_TRUE(keep());
    predicate->mutable_equal_to()->mutable_value()->set_string_value("cat");
    publish(type, payload.substr(0, payload.size() - 1));
    EXPECT_TRUE(keep());
    auto invalid = payload;
    invalid[type == 6 ? 0 : 3] = type == 6 ? 1 : 2;
    publish(type, invalid);  // Partial bitmap or inconsistent hash cardinality.
    EXPECT_TRUE(keep());
  }
}

TEST(IndexHintFilterTest, MissingOriginalOwnerNeverFallsBackToCurrentKeyOrLocalFile) {
  facebook::velox::filesystems::registerLocalFileSystem();
  const auto path = std::filesystem::temp_directory_path() /
      ("pangrova-unowned-index-" + std::to_string(::getpid()) + ".idx");
  const auto artifact = emptyBloomArtifact();
  { std::ofstream out(path, std::ios::binary); out.write(artifact.data(), artifact.size()); }
  std::vector<protocol::v2::IndexEvalHintDetail> hints(1);
  auto& hint = hints.front();
  hint.set_index_type("BLOOM_FILTER");
  bindPublishedArtifact(&hint, artifact);
  hint.set_data_file_path("/data/file.parquet");
  hint.mutable_predicate()->set_column("id");
  hint.mutable_predicate()->mutable_equal_to()->mutable_value()->set_int64_value(7);
  bool evaluated = false;
  auto keep = [&] { return IndexHintFilter::shouldKeepTypedSplit(&hints, hint.data_file_path(), &evaluated); };
  hint.set_index_file_path("file://" + path.string());
  EXPECT_FALSE(keep());
  EXPECT_TRUE(evaluated);
  hint.mutable_original_revision()->set_version_id("original");
  EXPECT_TRUE(keep());
  EXPECT_FALSE(evaluated);
  hint.clear_original_revision();
  hint.set_index_root_uri("s3://bucket/indexes");
  EXPECT_TRUE(keep());
  EXPECT_FALSE(evaluated);
  hint.clear_index_root_uri();
  for (const auto* key : {"s3://bucket/key", "oss://bucket/key", "cos://bucket/key", "file://other/key"}) {
    hint.set_index_file_path(key);
    EXPECT_TRUE(keep());
    EXPECT_FALSE(evaluated);
  }
  std::filesystem::remove(path);
}

TEST(IndexHintFilterTest, CanonicalTypedBloomHintPrunesOnlyValidatedNegative) {
  facebook::velox::filesystems::registerLocalFileSystem();
  auto path = std::filesystem::temp_directory_path() /
      ("pangrova-index-hint-" + std::to_string(::getpid()) + ".idx");
  const auto artifact = emptyBloomArtifact();
  { std::ofstream out(path, std::ios::binary); out.write(artifact.data(), artifact.size()); }

  std::vector<protocol::v2::IndexEvalHintDetail> hints(1);
  auto* hint = &hints.front();
  hint->set_index_type("BLOOM_FILTER");
  bindPublishedArtifact(hint, artifact);
  hint->set_index_file_path(path.string());
  hint->set_data_file_path("/data/file.parquet");
  hint->mutable_predicate()->set_column("user_id");
  hint->mutable_predicate()->mutable_equal_to()->mutable_value()->set_int64_value(1);

  bool evaluated = false;
  EXPECT_FALSE(IndexHintFilter::shouldKeepTypedSplit(
      &hints, "/data/file.parquet", &evaluated));
  EXPECT_TRUE(evaluated);
  evaluated = false;
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(
      &hints, "/other/file.parquet", &evaluated));
  EXPECT_FALSE(evaluated);

  hint->set_index_size_bytes(artifact.size() + 1);
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(
      &hints, "/data/file.parquet"));
  hint->clear_index_size_bytes();
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(
      &hints, "/data/file.parquet"));
  hint->set_index_size_bytes(artifact.size());
  hint->clear_index_sha256();
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(
      &hints, "/data/file.parquet"));

  std::string corrupt = artifact;
  corrupt.back() ^= 1;
  bindPublishedArtifact(hint, corrupt);
  { std::ofstream out(path, std::ios::binary); out.write(corrupt.data(), corrupt.size()); }
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(
      &hints, "/data/file.parquet"));
  std::filesystem::remove(path);
}

TEST(IndexHintFilterTest, BTreeHintPrunesOnlyAValidatedNegative) {
  facebook::velox::filesystems::registerLocalFileSystem();
  auto path = std::filesystem::temp_directory_path() /
      ("pangrova-index-btree-hint-" + std::to_string(::getpid()) + ".idx");
  const auto artifact = int64BTreeArtifact();
  { std::ofstream out(path, std::ios::binary); out.write(artifact.data(), artifact.size()); }

  std::vector<protocol::v2::IndexEvalHintDetail> hints(1);
  auto* hint = &hints.front();
  hint->set_index_type("BTREE");
  bindPublishedArtifact(hint, artifact);
  hint->set_index_file_path(path.string());
  hint->set_data_file_path("/data/file.parquet");
  hint->mutable_predicate()->set_column("value");
  auto* value = hint->mutable_predicate()->mutable_equal_to()->mutable_value();
  value->set_int64_value(2);

  bool evaluated = false;
  EXPECT_FALSE(IndexHintFilter::shouldKeepTypedSplit(
      &hints, "/data/file.parquet", &evaluated));
  EXPECT_TRUE(evaluated);
  value->set_int64_value(1);
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(&hints, "/data/file.parquet"));

  value->set_int32_value(1);
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(&hints, "/data/file.parquet"));
  value->set_int64_value(2);
  hint->set_index_size_bytes(artifact.size() + 1);
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(&hints, "/data/file.parquet"));
  hint->set_index_size_bytes(artifact.size());
  auto corrupt = artifact;
  corrupt.back() ^= 1;
  bindPublishedArtifact(hint, corrupt);
  { std::ofstream out(path, std::ios::binary); out.write(corrupt.data(), corrupt.size()); }
  EXPECT_TRUE(IndexHintFilter::shouldKeepTypedSplit(&hints, "/data/file.parquet"));
  std::filesystem::remove(path);
}

}  // namespace
}  // namespace pangrova::index
