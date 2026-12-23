#include "engine/split/ExactSourceIdentity.h"
#include "engine/split/ExactSourceReadGate.h"
#include "engine/split/SplitConfig.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <iterator>
#include <limits>
#include <map>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <unordered_set>
#include <utility>

#include <openssl/crypto.h>
#include <openssl/evp.h>

namespace pangrova::split {
namespace {
using namespace protocol::v2;

bool known(const google::protobuf::Message& message) {
  return message.GetReflection()->GetUnknownFields(message).empty();
}
bool nonblank(std::string_view value) {
  return std::any_of(value.begin(), value.end(), [](unsigned char c) { return c > 0x20; });
}
void frame(std::string& output, std::string_view value) {
  if (value.size() > std::numeric_limits<uint32_t>::max()) {
    throw std::invalid_argument("Exact source identity field exceeds its wire frame");
  }
  const auto length = static_cast<uint32_t>(value.size());
  for (int shift : {24, 16, 8, 0}) output.push_back(static_cast<char>((length >> shift) & 0xff));
  output.append(value);
}
std::string hex(std::string_view bytes) {
  constexpr char digits[] = "0123456789abcdef";
  std::string result;
  result.reserve(bytes.size() * 2);
  for (unsigned char byte : bytes) {
    result.push_back(digits[byte >> 4U]);
    result.push_back(digits[byte & 0xf]);
  }
  return result;
}

std::string digest(std::string_view input) {
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int size = 0;
  if (EVP_Digest(input.data(), input.size(), digest.data(), &size, EVP_sha256(), nullptr) != 1 || size != 32) {
    throw std::runtime_error("Cannot compute exact source split identity");
  }
  return {reinterpret_cast<const char*>(digest.data()), size};
}
std::string identity(const DataSplit& split, const ExactObjectRevisionRef& receipt) {
  std::string input;
  for (const auto& value : std::array<std::string, 13>{
      "pangrova-data-split-exact-v1", split.connector_id(), split.source_id(),
      split.source_snapshot(), split.data_object_id(), split.opaque_location(),
      std::to_string(split.start_offset()), std::to_string(split.length()),
      split.catalog().SerializeAsString(), std::string(resource::exactObjectProviderName(receipt.provider())),
      hex(receipt.scope_sha256()),
      receipt.object_key(), receipt.version_id()}) {
    frame(input, value);
  }
  frame(input, std::to_string(receipt.size_bytes()));
  // Iceberg v1 bytes are unchanged. The retained Paimon cohort additionally
  // commits its exact physical schema/row/partition declaration.
  if (split.has_paimon_exact_table_root()) {
    if (split.connector_id() != "paimon" || split.has_iceberg_exact_table_root() ||
        split.paimon_exact_table_root().empty() || split.paimon_exact_table_root().ends_with('/')) {
      throw std::invalid_argument("Exact Paimon publication requires its original table root");
    }
    frame(input, "paimon-retained-source-v1");
    frame(input, split.paimon_exact_table_root());
    if (split.has_external_paimon_read()) {
      const auto& marker = split.external_paimon_read();
      frame(input, "paimon-external-v161-read-v1");
      frame(input, marker.external_root());
      frame(input, marker.registration_id());
      frame(input, marker.registration_sha256());
      frame(input, marker.closure_sha256());
    }
  }
  if (split.connector_id() == "paimon") {
    frame(input, requiresPaimonExactMorReader(split) ? "paimon-primary-key-mor-v1"
        : (isPaimonMow(split) ? "paimon-primary-key-mow-v1" : "paimon-append-whole-file-v1"));
    frame(input, split.file_detail().SerializeAsString());
    frame(input, std::to_string(split.partition_values_size()));
    for (const auto& value : split.partition_values()) frame(input, value.SerializeAsString());
  }
  if (split.has_iceberg_exact_table_root()) {
    if (split.connector_id() != "iceberg" || split.iceberg_exact_table_root().empty() ||
        split.iceberg_exact_table_root().ends_with('/')) {
      throw std::invalid_argument("Exact table root requires an Iceberg source");
    }
    frame(input, "iceberg-warehouse");
    frame(input, split.iceberg_exact_table_root());
    if (split.file_detail().has_system_table()) {
      frame(input, "iceberg-metadata-json-v1");
      frame(input, split.file_detail().SerializeAsString());
    } else {
      frame(input, split.file_detail().iceberg().SerializeAsString());
      frame(input, split.file_detail().schema_evolution().SerializeAsString());
    }
  }
  if (split.has_external_iceberg_read()) {
    const auto& external = split.external_iceberg_read();
    frame(input, "iceberg-external-v161-read-v1");
    frame(input, external.external_root());
    frame(input, external.registration_id());
    frame(input, external.registration_sha256());
  }
  // Match the Java sealing order: external registration precedes partition values.
  if (split.has_iceberg_exact_table_root()) {
    frame(input, std::to_string(split.partition_values_size()));
    for (const auto& value : split.partition_values()) frame(input, value.SerializeAsString());
  }
  return std::string(kExactSourceSplitIdPrefix) + hex(digest(input));
}

const ExactObjectRevisionRef& requireSourceReceipt(const DataSplit& split,
    std::string_view connector, const char* message) {
  const auto& catalog = split.catalog();
  const auto& fingerprint = catalog.configuration_fingerprint();
  const auto& receipt = split.exact_source_revision();
  if (split.has_external_iceberg_read() || (split.has_external_paimon_read() && connector != "paimon") ||
      !split.has_catalog() || !split.has_exact_source_revision()
      || split.connector_id() != connector || catalog.connector_provider() != connector
      || !nonblank(catalog.catalog_name()) || !nonblank(catalog.catalog_incarnation_id())
      || catalog.catalog_revision() == 0 || catalog.catalog_revision() > INT64_MAX
      || fingerprint.algorithm() != Checksum::ALGORITHM_SHA256 || fingerprint.digest().size() != 32
      || !nonblank(split.source_id()) || !known(split) || !known(catalog) || !known(fingerprint)
      || !resource::validExactObjectRevisionEnvelope(receipt)) {
    throw std::invalid_argument(message);
  }
  return receipt;
}

std::string requireReceiptIdentity(const DataSplit& split, const ExactObjectRevisionRef& receipt) {
  const auto [bucket, key] = resource::requireExactObjectLocation(receipt.provider(), split.opaque_location(), false);
  (void)bucket;
  if (key != receipt.object_key()) throw std::invalid_argument("Exact source key differs from its provider URI");
  const auto expected = identity(split, receipt);
  if (split.split_id().size() != expected.size()
      || CRYPTO_memcmp(split.split_id().data(), expected.data(), expected.size()) != 0) {
    throw std::invalid_argument("Exact source identity differs from its retained original version");
  }
  return expected;
}

// Java String.isBlank uses Character.isWhitespace, not every Unicode
// space separator. Match that finite UTF-8 set for this canonical cohort.
bool javaBlank(std::string_view value) {
  constexpr std::array<std::string_view, 15> whitespace{
      "\xE1\x9A\x80",
      "\xE2\x80\x80", "\xE2\x80\x81", "\xE2\x80\x82", "\xE2\x80\x83",
      "\xE2\x80\x84", "\xE2\x80\x85", "\xE2\x80\x86", "\xE2\x80\x88",
      "\xE2\x80\x89", "\xE2\x80\x8A", "\xE2\x80\xA8", "\xE2\x80\xA9",
      "\xE2\x81\x9F", "\xE3\x80\x80"};
  while (!value.empty()) {
    const auto first = static_cast<unsigned char>(value.front());
    if (first == 0x20 || (first >= 9 && first <= 13) || (first >= 0x1c && first <= 0x1f)) {
      value.remove_prefix(1);
    } else {
      auto found = std::find_if(whitespace.begin(), whitespace.end(),
          [&](std::string_view codepoint) { return value.starts_with(codepoint); });
      if (found == whitespace.end()) return false;
      value.remove_prefix(found->size());
    }
  }
  return true;
}

[[noreturn]] void unsupportedPaimon() {
  throw std::invalid_argument("Exact Paimon source requires its whole append-only Parquet file "
      "without schema changes, merge, deletes or dependent sidecars");
}

// These accepted shapes contain no map entries. Reconstruct the exact
// canonical messages, including presence of empty nested messages, just
// like the Java contract; extra or unknown fields must not survive.
template <typename Message>
bool sameShape(const Message& actual, const Message& expected) {
  return actual.SerializeAsString() == expected.SerializeAsString();
}

void requirePaimonScan(const PhysicalFileScanDetail& scan) {
  if (scan.physical_rows() > INT64_MAX || scan.file_schema_id() > INT64_MAX) unsupportedPaimon();
  PhysicalFileScanDetail expected;
  expected.set_physical_rows(scan.physical_rows());
  expected.set_row_start(0);
  expected.set_row_end(scan.physical_rows());
  expected.set_file_schema_id(scan.file_schema_id());
  expected.mutable_schema_evolution();
  if (!sameShape(scan, expected)) unsupportedPaimon();
}

void requirePaimonAppend(const DataSplit& split, const PaimonSplitDetail& paimon) {
  if (paimon.snapshot_id() <= 0 || split.source_snapshot() != std::to_string(paimon.snapshot_id())
      || paimon.lsm_levels_size() != 1) unsupportedPaimon();
  PaimonSplitDetail expected;
  expected.set_read_mode(PAIMON_READ_MODE_APPEND);
  expected.set_bucket_id(paimon.bucket_id());
  expected.set_snapshot_id(paimon.snapshot_id());
  expected.set_merge_engine(PAIMON_MERGE_ENGINE_DEDUPLICATE);
  expected.set_changelog_producer(PAIMON_CHANGELOG_PRODUCER_NONE);
  expected.mutable_merge_policy();
  *expected.add_lsm_levels() = paimon.lsm_levels(0);
  if (!sameShape(paimon, expected)) unsupportedPaimon();
}

void requirePaimonFile(const DataSplit& split, const PhysicalFileScanDetail& scan, const LsmLevelDetail& level) {
  if (level.level() < 0 || level.files_size() != 1) unsupportedPaimon();
  LsmLevelDetail expectedLevel;
  expectedLevel.set_level(level.level());
  expectedLevel.set_total_record_count(static_cast<int64_t>(scan.physical_rows()));
  *expectedLevel.add_files() = level.files(0);
  if (!sameShape(level, expectedLevel)) unsupportedPaimon();
  const auto& file = level.files(0);
  if (file.min_sequence_number() > INT64_MAX || file.max_sequence_number() > INT64_MAX
      || file.max_sequence_number() < file.min_sequence_number()) unsupportedPaimon();
  PhysicalFileReference expectedFile;
  expectedFile.set_opaque_location(split.opaque_location());
  expectedFile.set_file_format(FILE_FORMAT_PARQUET);
  *expectedFile.mutable_scan() = scan;
  expectedFile.set_file_size(split.length());
  expectedFile.set_min_sequence_number(file.min_sequence_number());
  expectedFile.set_max_sequence_number(file.max_sequence_number());
  if (!sameShape(file, expectedFile)) unsupportedPaimon();
}

void requirePaimonPartitions(const DataSplit& split) {
  std::string_view previous;
  for (const auto& value : split.partition_values()) {
    const auto& column = value.column_name();
    const auto ordered = std::lexicographical_compare(previous.begin(), previous.end(),
        column.begin(), column.end(), [](unsigned char left, unsigned char right) { return left < right; });
    if (javaBlank(column) || (!previous.empty() && !ordered)) unsupportedPaimon();
    PartitionValue expected;
    expected.set_column_name(column);
    auto* typed = expected.mutable_value();
    typed->mutable_type()->set_canonical_sql("VARCHAR");
    typed->set_string_value(value.value().string_value());
    if (!sameShape(value, expected)) unsupportedPaimon();
    previous = column;
  }
}

[[noreturn]] void unsupportedPaimonMow() {
  throw std::invalid_argument("Exact Paimon MOW requires one visible immutable Parquet file and its retained vector");
}

void requirePaimonMowSidecar(const DataSplit& split, const ExactObjectRevisionRef& primary,
    const DeletionVectorReference& vector, uint64_t physicalRows) {
  constexpr uint64_t kMaximumVectorBytes = 64ULL * 1024 * 1024;
  const auto& revision = vector.exact_revision();
  if (!vector.has_exact_revision() || !known(vector) || !resource::validExactObjectRevisionEnvelope(revision)
      || vector.byte_offset() > INT64_MAX || vector.byte_length() < 4 || vector.byte_length() > kMaximumVectorBytes
      || vector.physical_rows() != physicalRows || vector.opaque_location() == split.opaque_location()
      || (vector.has_cardinality() && vector.cardinality() > physicalRows)
      || revision.provider() != primary.provider()
      || CRYPTO_memcmp(revision.scope_sha256().data(), primary.scope_sha256().data(), 32) != 0
      || vector.byte_offset() > revision.size_bytes()
      || vector.byte_length() > revision.size_bytes() - vector.byte_offset()) unsupportedPaimonMow();
  const auto [bucket, key] = resource::requireExactObjectLocation(revision.provider(), vector.opaque_location(), false);
  (void)bucket;
  if (key != revision.object_key()) unsupportedPaimonMow();
}

void requirePaimonMow(const DataSplit& split, const ExactObjectRevisionRef& primary) {
  const auto& detail = split.file_detail();
  const auto& paimon = detail.paimon();
  const auto& scan = detail.physical_file_scan();
  auto physicalScan = scan;
  physicalScan.clear_deletion_vector();
  requirePaimonScan(physicalScan);
  if (scan.physical_rows() == 0 || paimon.lsm_levels_size() != 1 || paimon.snapshot_id() <= 0
      || split.source_snapshot() != std::to_string(paimon.snapshot_id()) || paimon.bucket_id() < 0
      || paimon.primary_keys().empty() || split.partition_values_size() != 0) unsupportedPaimonMow();
  PaimonSplitDetail expected;
  expected.set_read_mode(PAIMON_READ_MODE_PRIMARY_KEY);
  expected.set_bucket_id(paimon.bucket_id());
  expected.set_snapshot_id(paimon.snapshot_id());
  expected.set_deletion_vectors_enabled(true);
  expected.set_merge_engine(PAIMON_MERGE_ENGINE_DEDUPLICATE);
  expected.set_changelog_producer(PAIMON_CHANGELOG_PRODUCER_NONE);
  expected.mutable_merge_policy();
  std::unordered_set<std::string> keys;
  for (const auto& key : paimon.primary_keys()) {
    if (javaBlank(key) || !keys.emplace(key).second) unsupportedPaimonMow();
    expected.add_primary_keys(key);
  }
  *expected.add_lsm_levels() = paimon.lsm_levels(0);
  if (!sameShape(paimon, expected)) unsupportedPaimonMow();
  const auto& level = paimon.lsm_levels(0);
  if (level.level() <= 0 || level.files_size() != 1) unsupportedPaimonMow();
  LsmLevelDetail expectedLevel;
  expectedLevel.set_level(level.level());
  expectedLevel.set_total_record_count(static_cast<int64_t>(scan.physical_rows()));
  *expectedLevel.add_files() = level.files(0);
  if (!sameShape(level, expectedLevel)) unsupportedPaimonMow();
  const auto& file = level.files(0);
  if (file.min_sequence_number() > INT64_MAX || file.max_sequence_number() > INT64_MAX
      || file.max_sequence_number() < file.min_sequence_number()) unsupportedPaimonMow();
  PhysicalFileReference expectedFile;
  expectedFile.set_opaque_location(split.opaque_location());
  expectedFile.set_file_format(FILE_FORMAT_PARQUET);
  *expectedFile.mutable_scan() = scan;
  expectedFile.set_file_size(split.length());
  expectedFile.set_min_sequence_number(file.min_sequence_number());
  expectedFile.set_max_sequence_number(file.max_sequence_number());
  *expectedFile.mutable_exact_revision() = primary;
  if (!sameShape(file, expectedFile)) unsupportedPaimonMow();
  if (scan.has_deletion_vector()) requirePaimonMowSidecar(split, primary, scan.deletion_vector(), scan.physical_rows());
}

void requirePaimonShape(const DataSplit& split, const ExactObjectRevisionRef& receipt) {
  const auto& detail = split.file_detail();
  if (!split.has_file_detail() || !detail.has_paimon() || !detail.has_physical_file_scan()
      || split.start_offset() != 0 || split.length() == 0 || split.length() > INT64_MAX
      || split.length() != receipt.size_bytes() || split.data_object_id() != split.opaque_location()) {
    unsupportedPaimon();
  }
  FileSplitDetail expected;
  expected.set_file_format(FILE_FORMAT_PARQUET);
  *expected.mutable_paimon() = detail.paimon();
  *expected.mutable_physical_file_scan() = detail.physical_file_scan();
  if (!sameShape(detail, expected)) unsupportedPaimon();
  if (isPaimonMow(split)) {
    requirePaimonMow(split, receipt);
    return;
  }
  requirePaimonScan(detail.physical_file_scan());
  requirePaimonAppend(split, detail.paimon());
  requirePaimonFile(split, detail.physical_file_scan(), detail.paimon().lsm_levels(0));
  requirePaimonPartitions(split);
}

[[noreturn]] void unsupportedPaimonMor() {
  throw std::invalid_argument("Exact Paimon MOR requires its original fixed-bucket primary-key group");
}

void requirePaimonMorDetail(const DataSplit& split, const ExactObjectRevisionRef& primary) {
  const auto& detail = split.file_detail();
  const auto& paimon = detail.paimon();
  if (!requiresPaimonExactMorReader(split) || split.has_iceberg_exact_table_root()
      || split.paimon_exact_table_root().empty() || split.paimon_exact_table_root().ends_with('/')
      || !detail.has_physical_file_scan() || split.partition_values_size() != 0
      || split.start_offset() != 0 || split.length() == 0 || split.length() != primary.size_bytes()
      || split.length() > INT64_MAX || split.data_object_id() != split.opaque_location()
      || paimon.snapshot_id() <= 0 || split.source_snapshot() != std::to_string(paimon.snapshot_id())
      || paimon.bucket_id() < 0 || paimon.primary_keys().empty() || paimon.lsm_levels().empty()) {
    unsupportedPaimonMor();
  }
  FileSplitDetail expected;
  expected.set_file_format(FILE_FORMAT_PARQUET);
  *expected.mutable_paimon() = paimon;
  *expected.mutable_physical_file_scan() = detail.physical_file_scan();
  if (!sameShape(detail, expected)) unsupportedPaimonMor();
  const bool lookup = paimon.changelog_producer() == PAIMON_CHANGELOG_PRODUCER_LOOKUP;
  if (lookup && primary.provider() != ExactObjectRevisionRef::PROVIDER_S3) unsupportedPaimonMor();
  // The top-level scan must equal the first validated file, including its dependent range.
  PaimonSplitDetail expectedPaimon;
  expectedPaimon.set_read_mode(PAIMON_READ_MODE_PRIMARY_KEY);
  expectedPaimon.set_bucket_id(paimon.bucket_id());
  expectedPaimon.set_snapshot_id(paimon.snapshot_id());
  expectedPaimon.set_merge_engine(PAIMON_MERGE_ENGINE_DEDUPLICATE);
  expectedPaimon.set_changelog_producer(lookup ? PAIMON_CHANGELOG_PRODUCER_LOOKUP : PAIMON_CHANGELOG_PRODUCER_NONE);
  expectedPaimon.set_deletion_vectors_enabled(lookup);
  expectedPaimon.set_needs_merge(true);
  expectedPaimon.mutable_merge_policy();
  std::unordered_set<std::string> keys;
  for (const auto& key : paimon.primary_keys()) {
    if (javaBlank(key) || !keys.emplace(key).second) unsupportedPaimonMor();
    expectedPaimon.add_primary_keys(key);
  }
  *expectedPaimon.mutable_lsm_levels() = paimon.lsm_levels();
  if (!sameShape(paimon, expectedPaimon)) unsupportedPaimonMor();
}

bool unsignedUriBefore(std::string_view left, std::string_view right) {
  return std::lexicographical_compare(left.begin(), left.end(), right.begin(), right.end(),
      [](unsigned char a, unsigned char b) { return a < b; });
}
bool canonicalMorFileBefore(const PhysicalFileReference& previous, const PhysicalFileReference& current) {
  if (previous.min_sequence_number() != current.min_sequence_number()) {
    return previous.min_sequence_number() < current.min_sequence_number();
  }
  if (previous.max_sequence_number() != current.max_sequence_number()) {
    return previous.max_sequence_number() < current.max_sequence_number();
  }
  return unsignedUriBefore(previous.opaque_location(), current.opaque_location());
}

uint64_t morTargetSchema(const PhysicalFileScanDetail& scan) {
  return scan.schema_evolution().column_mappings().empty() ? scan.file_schema_id() : 1;
}

void requireMorAddition(const PhysicalFileScanDetail& scan, const PaimonSplitDetail& paimon,
    const ExactObjectRevisionRef& primary) {
  const auto& evolution = scan.schema_evolution();
  const int count = evolution.column_mappings_size();
  if (count < 2 || scan.file_schema_id() != 0 || paimon.deletion_vectors_enabled()
      || primary.provider() != ExactObjectRevisionRef::PROVIDER_S3) unsupportedPaimonMor();
  SchemaEvolution expected;
  std::unordered_set<std::string> names;
  for (int i = 0; i < count; ++i) {
    const auto& name = evolution.column_mappings(i).target_name();
    if (javaBlank(name) || !names.insert(name).second) unsupportedPaimonMor();
    auto* mapping = expected.add_column_mappings();
    mapping->set_source_field_id(i == count - 1 ? -1 : i);
    mapping->set_target_field_id(i);
    mapping->set_source_name(name);
    mapping->set_target_name(name);
  }
  for (const auto& key : paimon.primary_keys()) {
    if (!names.contains(key) || evolution.column_mappings(count - 1).target_name() == key) unsupportedPaimonMor();
  }
  if (!sameShape(evolution, expected)) unsupportedPaimonMor();
}

void requireMorFileShape(const PhysicalFileReference& file, const ExactObjectRevisionRef& primary,
    const FileSplitDetail& detail, const SchemaEvolution*& addition) {
  const auto& receipt = file.exact_revision();
  if (!file.has_exact_revision() || !resource::validExactObjectRevisionEnvelope(receipt)
      || receipt.provider() != primary.provider()
      || CRYPTO_memcmp(receipt.scope_sha256().data(), primary.scope_sha256().data(), 32) != 0
      || !file.has_scan() || morTargetSchema(file.scan()) != morTargetSchema(detail.physical_file_scan())
      || file.file_size() == 0 || file.file_size() > INT64_MAX || file.file_size() != receipt.size_bytes()
      || file.min_sequence_number() > INT64_MAX || file.max_sequence_number() > INT64_MAX
      || file.max_sequence_number() < file.min_sequence_number()) {
    unsupportedPaimonMor();
  }
  auto physical = file.scan();
  physical.clear_deletion_vector();
  if (!file.scan().schema_evolution().column_mappings().empty()) {
    requireMorAddition(file.scan(), detail.paimon(), primary);
    if (addition && !sameShape(*addition, file.scan().schema_evolution())) unsupportedPaimonMor();
    addition = &file.scan().schema_evolution();
    physical.mutable_schema_evolution()->Clear();
  }
  requirePaimonScan(physical);
  const auto [bucket, key] = resource::requireExactObjectLocation(receipt.provider(), file.opaque_location(), false);
  (void)bucket;
  if (key != receipt.object_key()) unsupportedPaimonMor();
  PhysicalFileReference expected;
  expected.set_opaque_location(file.opaque_location());
  expected.set_file_format(FILE_FORMAT_PARQUET);
  expected.set_file_size(file.file_size());
  *expected.mutable_scan() = file.scan();
  expected.set_min_sequence_number(file.min_sequence_number());
  expected.set_max_sequence_number(file.max_sequence_number());
  *expected.mutable_exact_revision() = receipt;
  if (!sameShape(file, expected)) unsupportedPaimonMor();
}

std::vector<ExactSourceIdentity> requirePaimonMorMembers(const DataSplit& split) {
  constexpr size_t kMaximumGroupMembers = 256; // PaimonRetainedFileRead.MAX_BATCH
  const auto& primary = requireSourceReceipt(split, "paimon",
      "Exact Paimon MOR source requires its original catalog and publication");
  if (javaBlank(split.catalog().catalog_name()) || javaBlank(split.catalog().catalog_incarnation_id())
      || javaBlank(split.source_id()) || javaBlank(primary.version_id()) || javaBlank(primary.object_key())) {
    unsupportedPaimonMor();
  }
  requirePaimonMorDetail(split, primary);
  const auto& detail = split.file_detail();
  if (static_cast<size_t>(detail.paimon().lsm_levels_size()) > kMaximumGroupMembers) unsupportedPaimonMor();
  const auto& first = detail.paimon().lsm_levels(0);
  if (first.files().empty()) unsupportedPaimonMor();
  const SchemaEvolution* addition = nullptr;
  const auto& primaryFile = first.files(0);
  if (primaryFile.opaque_location() != split.opaque_location()
      || !sameShape(primaryFile.exact_revision(), primary)
      || !sameShape(primaryFile.scan(), detail.physical_file_scan())) unsupportedPaimonMor();

  const auto catalog = split.catalog().SerializeAsString();
  std::vector<ExactSourceIdentity> members;
  std::unordered_set<std::string> files;
  std::map<std::string, std::string> indexes;
  std::map<std::string, std::map<uint64_t, uint64_t>> ranges;
  int64_t previousLevel = std::numeric_limits<int64_t>::max();
  for (const auto& level : detail.paimon().lsm_levels()) {
    if (level.level() < 0 || level.level() >= previousLevel || level.files().empty()) unsupportedPaimonMor();
    previousLevel = level.level();
    const PhysicalFileReference* previousFile = nullptr;
    uint64_t rows = 0;
    for (const auto& file : level.files()) {
      if (members.size() >= kMaximumGroupMembers || !files.emplace(file.opaque_location()).second
          || (previousFile && !canonicalMorFileBefore(*previousFile, file))) unsupportedPaimonMor();
      requireMorFileShape(file, primary, detail, addition);
      if (indexes.contains(file.opaque_location())) unsupportedPaimonMor();
      if (file.scan().has_deletion_vector()) {
        if (!detail.paimon().deletion_vectors_enabled() || level.level() == 0) unsupportedPaimonMor();
        const auto& vector = file.scan().deletion_vector();
        requirePaimonMowSidecar(split, primary, vector, file.scan().physical_rows());
        const auto& uri = vector.opaque_location();
        auto [entry, inserted] = indexes.emplace(uri, vector.exact_revision().SerializeAsString());
        if (files.contains(uri) || (!inserted && entry->second != vector.exact_revision().SerializeAsString())) {
          unsupportedPaimonMor();
        }
        auto& extents = ranges[uri];
        const auto start = vector.byte_offset();
        const auto end = start + vector.byte_length();
        const auto next = extents.lower_bound(start);
        if ((next != extents.end() && next->first < end)
            || (next != extents.begin() && std::prev(next)->second > start)) unsupportedPaimonMor();
        extents.emplace(start, end);
      }
      if (files.size() + indexes.size() > kMaximumGroupMembers) unsupportedPaimonMor();
      if (file.scan().physical_rows() > static_cast<uint64_t>(INT64_MAX) - rows) unsupportedPaimonMor();
      rows += file.scan().physical_rows();
      const auto& receipt = file.exact_revision();
      members.push_back({receipt.provider(), file.opaque_location(), receipt.object_key(), receipt.version_id(),
          receipt.scope_sha256(), catalog, {}, receipt.size_bytes(), split.paimon_exact_table_root(), true});
      previousFile = &file;
    }
    LsmLevelDetail expectedLevel;
    expectedLevel.set_level(level.level());
    expectedLevel.set_total_record_count(static_cast<int64_t>(rows));
    *expectedLevel.mutable_files() = level.files();
    if (!sameShape(level, expectedLevel)) unsupportedPaimonMor();
  }
  const auto group = requireReceiptIdentity(split, primary);
  for (size_t ordinal = 0; ordinal < members.size(); ++ordinal) {
    members[ordinal].read_name = group + ":member:" + std::to_string(ordinal);
  }
  return members;
}
bool canonicalIndexUuid(std::string_view id) {
  if (id.size() != 36) return false;
  for (size_t i = 0; i < id.size(); ++i) {
    if (i == 8 || i == 13 || i == 18 || i == 23) {
      if (id[i] != '-') return false;
    } else if (!((id[i] >= '0' && id[i] <= '9') || (id[i] >= 'a' && id[i] <= 'f'))) {
      return false;
    }
  }
  return true;
}

[[noreturn]] void invalidScalarHint() {
  throw std::invalid_argument("Expected a scalar index revision on its exact managed data file");
}

// A scalar artifact is independently versioned. Its route is checked again against
// the live task binding before I/O. It never replaces the original data identity.
DataSplit requireScalarOriginal(const DataSplit& split) {
  const auto& detail = split.file_detail();
  const auto& source = split.exact_source_revision();
  const auto provider = source.provider();
  if (!split.has_exact_source_revision() || !resource::validExactObjectRevisionEnvelope(source) ||
      split.has_external_iceberg_read() ||
      split.has_external_paimon_read() || split.has_lance_exact_table_root() ||
      split.has_iceberg_exact_table_root() == split.has_paimon_exact_table_root() ||
      detail.file_format() != FILE_FORMAT_PARQUET) invalidScalarHint();
  if (split.has_iceberg_exact_table_root()) {
    if (!detail.has_iceberg() || !detail.iceberg().delete_files().empty() ||
        detail.read_unit_case() != FileSplitDetail::READ_UNIT_NOT_SET) invalidScalarHint();
  } else if (!detail.has_paimon() || detail.paimon().read_mode() != PAIMON_READ_MODE_APPEND) {
    invalidScalarHint();
  }

  auto table = split.source_id();
  if (std::count(table.begin(), table.end(), '.') != 2 || table.find('/') != std::string::npos ||
      table.substr(0, table.find('.')) != split.catalog().catalog_name()) invalidScalarHint();
  const auto schema = table.find('.') + 1;
  const auto last = table.rfind('.');
  if (javaBlank(table.substr(schema, last - schema)) || javaBlank(table.substr(last + 1))) invalidScalarHint();
  std::replace(table.begin(), table.end(), '.', '/');
  const auto& root = detail.index_eval_hints(0).index_root_uri();
  const auto bucket = resource::requireExactObjectLocation(provider, split.opaque_location(), false).first;
  if (resource::requireExactObjectLocation(provider, root, false).first != bucket) invalidScalarHint();
  const auto prefix = root + "/v3/" + table + "/";
  const auto suffix = "/" + hex(digest(split.opaque_location())).substr(0, 32) + ".idx";
  for (const auto& hint : detail.index_eval_hints()) {
    const auto& type = hint.index_type();
    const auto& receipt = hint.original_revision();
    const auto& path = hint.index_file_path();
    const auto& predicate = hint.predicate();
    const auto& box = predicate.spatial_query();
    const bool spatial = type != "R_TREE" || (predicate.has_spatial_query() && known(box) &&
        box.op() == "INTERSECTS" && std::isfinite(box.min_x()) && std::isfinite(box.min_y()) &&
        std::isfinite(box.max_x()) && std::isfinite(box.max_y()) &&
        box.min_x() <= box.max_x() && box.min_y() <= box.max_y());
    if (!known(hint) || !known(predicate) || javaBlank(predicate.column()) ||
        predicate.predicate_case() == IndexPredicate::PREDICATE_NOT_SET ||
        (type != "BLOOM_FILTER" && type != "BTREE" && type != "NGRAM_BLOOM_FILTER" && type != "BITMAP" &&
            type != "HASH" && type != "R_TREE") || !spatial || hint.index_root_uri() != root || hint.data_file_path() != split.opaque_location() ||
        hint.index_sha256().size() != 32 || hint.index_size_bytes() < 20 ||
        hint.index_size_bytes() > 50ULL * 1024 * 1024 ||
        !canonicalIndexUuid(hint.index_id()) || hint.generation() < 0 || !hint.has_original_revision() ||
        !resource::validExactObjectRevisionEnvelope(receipt) || receipt.provider() != provider ||
        javaBlank(receipt.version_id()) || receipt.scope_sha256() == source.scope_sha256() ||
        receipt.scope_sha256() != detail.index_eval_hints(0).original_revision().scope_sha256() ||
        receipt.size_bytes() != hint.index_size_bytes() ||
        resource::requireExactObjectLocation(provider, path, false).second != receipt.object_key()) invalidScalarHint();
    const auto base = prefix + hint.index_id() + "/g";
    if (!path.starts_with(base) || !path.ends_with(suffix)) invalidScalarHint();
    const auto start = base.size();
    const auto end = path.find('/', start);
    if (end == std::string::npos || end <= start || end + 37 + suffix.size() != path.size() ||
        !canonicalIndexUuid(std::string_view(path).substr(end + 1, 36))) invalidScalarHint();
    int32_t physical = -1;
    const auto parsed = std::from_chars(path.data() + start, path.data() + end, physical);
    if (parsed.ec != std::errc{} || parsed.ptr != path.data() + end || physical < 0 ||
        physical > hint.generation() || std::to_string(physical) != path.substr(start, end - start)) {
      invalidScalarHint();
    }
  }
  auto original = split;
  original.mutable_file_detail()->clear_index_eval_hints();
  return original;
}
}  // namespace

ExactSourceIdentity requireExactSourceIdentity(const DataSplit& split) {
  if (!split.file_detail().index_eval_hints().empty()) {
    return requireExactSourceIdentity(requireScalarOriginal(split));
  }
  if (split.has_paimon_exact_table_root()) {
    if (split.has_external_paimon_read()) {
      const auto& marker = split.external_paimon_read();
      const auto& id = marker.registration_id();
      if (!known(marker) || id.empty() || id.size() > 128 ||
          id.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-") != std::string::npos ||
          marker.registration_sha256().size() != 32 || marker.closure_sha256().size() != 32 ||
          marker.external_root().empty() || !split.partition_values().empty() ||
          split.exact_source_revision().provider() != ExactObjectRevisionRef::PROVIDER_OSS ||
          split.file_detail().paimon().read_mode() != PAIMON_READ_MODE_APPEND) {
        throw std::invalid_argument("Expected the original external Paimon OSS APPEND registration");
      }
    }
    const auto expected = inspectPaimonExactSourceIdentity(split);
    const auto& receipt = split.exact_source_revision();
    return {receipt.provider(), split.opaque_location(), receipt.object_key(), receipt.version_id(),
        receipt.scope_sha256(), split.catalog().SerializeAsString(), expected, receipt.size_bytes(),
        split.paimon_exact_table_root(), true, split.external_paimon_read().external_root(),
        split.external_paimon_read().registration_sha256(), split.external_paimon_read().closure_sha256()};
  }
  const auto& receipt = requireSourceReceipt(split, "iceberg",
      "Exact source receipt requires its Iceberg storage deployment");
  const auto& catalog = split.catalog();
  const auto& detail = split.file_detail();
  if (detail.has_system_table()) {
    const auto kind = detail.system_table().kind();
    std::string_view suffix;
    switch (kind) {
      case SystemTableSplitDetail::ICEBERG_SNAPSHOTS: suffix = "$snapshots"; break;
      case SystemTableSplitDetail::ICEBERG_HISTORY: suffix = "$history"; break;
      case SystemTableSplitDetail::ICEBERG_REFS: suffix = "$refs"; break;
      default: throw std::invalid_argument("Unsupported exact Iceberg metadata table");
    }
    FileSplitDetail expectedDetail;
    expectedDetail.set_file_format(FILE_FORMAT_METADATA_JSON);
    expectedDetail.mutable_system_table()->set_kind(kind);
    if (!split.has_iceberg_exact_table_root() || receipt.provider() != ExactObjectRevisionRef::PROVIDER_S3 ||
        !split.source_id().ends_with(suffix) || detail.SerializeAsString() != expectedDetail.SerializeAsString() ||
        split.data_object_id() != split.opaque_location() || split.source_snapshot() != split.opaque_location() ||
        split.partition_values_size() != 0 || split.start_offset() != 0 || split.length() == 0 ||
        split.length() > INT64_MAX || split.length() != receipt.size_bytes()) {
      throw std::invalid_argument("Exact Iceberg metadata requires the complete accepted JSON object");
    }
    const auto expected = requireReceiptIdentity(split, receipt);
    return {receipt.provider(), split.opaque_location(), receipt.object_key(), receipt.version_id(),
        receipt.scope_sha256(), catalog.SerializeAsString(), expected, receipt.size_bytes(),
        split.iceberg_exact_table_root()};
  }
  const auto& iceberg = detail.iceberg();
  if (!split.has_file_detail() || !detail.has_iceberg() || detail.has_scan_partition()
      || detail.has_physical_file_scan() || detail.has_schema_descriptor_ref() || detail.index_eval_hints_size() != 0
      || detail.file_format() != FILE_FORMAT_PARQUET || !iceberg.delete_files().empty()
      || !known(detail) || !known(iceberg)
      || (iceberg.read_mode() != ICEBERG_READ_MODE_SNAPSHOT
          && iceberg.read_mode() != ICEBERG_READ_MODE_TIME_TRAVEL)
      || iceberg.snapshot_id() <= 0 || iceberg.content() != 0 || iceberg.from_snapshot_id() != 0
      || iceberg.to_snapshot_id() != 0 || split.source_snapshot() != std::to_string(iceberg.snapshot_id())
      || split.data_object_id() != split.opaque_location() || split.start_offset() != 0 || split.length() == 0
      || split.length() > INT64_MAX || split.length() != iceberg.data_file_size_bytes()
      || split.length() != receipt.size_bytes()) {
    throw std::invalid_argument("Exact source receipt requires whole Parquet with one snapshot and no dependent files");
  }
  const auto expected = requireReceiptIdentity(split, receipt);
  return {receipt.provider(), split.opaque_location(), receipt.object_key(), receipt.version_id(),
      receipt.scope_sha256(), catalog.SerializeAsString(), expected, receipt.size_bytes(), split.iceberg_exact_table_root()};
}

std::string inspectPaimonExactSourceIdentity(const DataSplit& split) {
  if (!split.file_detail().index_eval_hints().empty()) {
    return inspectPaimonExactSourceIdentity(requireScalarOriginal(split));
  }
  const auto& receipt = requireSourceReceipt(split, "paimon",
      "Exact source receipt requires its Paimon storage deployment");
  const auto& catalog = split.catalog();
  if (javaBlank(catalog.catalog_name()) || javaBlank(catalog.catalog_incarnation_id())
      || javaBlank(split.source_id()) || javaBlank(receipt.version_id()) || javaBlank(receipt.object_key())) {
    unsupportedPaimon();
  }
  requirePaimonShape(split, receipt);
  return requireReceiptIdentity(split, receipt);
}

namespace {

void requireIcebergDeleteScope(const DataSplit& source, const DeleteFileDetail& file,
    const ExactObjectRevisionRef& base, const ExactObjectRevisionRef& original) {
  const auto [bucket, key] = resource::requireExactObjectLocation(original.provider(), file.opaque_location(), false);
  const auto [baseBucket, baseKey] = resource::requireExactObjectLocation(base.provider(), source.opaque_location(), false);
  const auto [rootBucket, rootKey] = resource::requireExactObjectLocation(
      base.provider(), source.iceberg_exact_table_root(), true);
  const auto prefix = std::string(rootKey) + "/";
  if (bucket != rootBucket || baseBucket != rootBucket || rootKey.empty() ||
      key != original.object_key() || baseKey != base.object_key() || key == baseKey ||
      !key.starts_with(prefix) || !baseKey.starts_with(prefix)) {
    throw std::invalid_argument("Retained Iceberg delete dependency differs from its original table root");
  }
}

}  // namespace

IcebergPositionDependencyConfig requireIcebergPositionDependencyShape(
    const DataSplit& source, const DeleteFileDetail& file) {
  const auto& evidence = file.position_dependency();
  const auto& original = evidence.original_revision();
  const auto& base = source.exact_source_revision();
  const auto& iceberg = source.file_detail().iceberg();
  if (!source.has_file_detail() || !source.file_detail().has_iceberg() ||
      !source.has_iceberg_exact_table_root() || !source.has_exact_source_revision() ||
      !file.has_position_dependency() || file.has_equality_dependency() ||
      file.delete_type() != DELETE_FILE_TYPE_POSITION || !file.equality_field_ids().empty() ||
      !file.equality_fields().empty() || !file.deletion_vector_location().empty() ||
      !known(file) || !known(evidence) || !resource::validExactObjectRevisionEnvelope(base) ||
      !evidence.has_original_revision() || !resource::validExactObjectRevisionEnvelope(original) ||
      original.provider() != base.provider() || original.scope_sha256() != base.scope_sha256() ||
      evidence.content_sha256().size() != 32 || !evidence.has_data_record_count() ||
      evidence.data_record_count() > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
      file.file_size() <= 0 || original.size_bytes() != static_cast<uint64_t>(file.file_size()) ||
      file.record_count() < 0 || iceberg.data_sequence_number() < 0 ||
      file.data_sequence_number() < iceberg.data_sequence_number()) {
    throw std::invalid_argument("Invalid retained Iceberg position dependency descriptor");
  }
  requireIcebergDeleteScope(source, file, base, original);
  return {original.SerializeAsString(), evidence.content_sha256(), evidence.data_record_count()};
}

IcebergEqualityDependencyConfig requireIcebergEqualityDependencyShape(
    const DataSplit& source, const DeleteFileDetail& file) {
  const auto& evidence = file.equality_dependency();
  const auto& original = evidence.original_revision();
  const auto& base = source.exact_source_revision();
  const auto& iceberg = source.file_detail().iceberg();
  if (!source.has_file_detail() || !source.file_detail().has_iceberg() ||
      !file.has_equality_dependency() || file.has_position_dependency() ||
      file.delete_type() != DELETE_FILE_TYPE_EQUALITY ||
      !file.GetReflection()->GetUnknownFields(file).empty() ||
      !evidence.GetReflection()->GetUnknownFields(evidence).empty() ||
      !source.has_iceberg_exact_table_root() || !source.has_exact_source_revision() ||
      !resource::validExactObjectRevisionEnvelope(base) ||
      !evidence.has_original_revision() || !resource::validExactObjectRevisionEnvelope(original) ||
      original.provider() != base.provider() || original.scope_sha256() != base.scope_sha256() ||
      evidence.content_sha256().size() != 32 || file.file_size() <= 0 ||
      original.size_bytes() != static_cast<uint64_t>(file.file_size()) ||
      file.record_count() < 0 || !file.deletion_vector_location().empty() ||
      iceberg.data_sequence_number() < 0 || file.data_sequence_number() <= iceberg.data_sequence_number() ||
      evidence.fields_size() == 0 || evidence.fields_size() != file.equality_field_ids_size() ||
      evidence.fields_size() != file.equality_fields_size()) {
    throw std::invalid_argument("Invalid retained Iceberg equality dependency descriptor");
  }
  requireIcebergDeleteScope(source, file, base, original);
  IcebergEqualityDependencyConfig result{original.SerializeAsString(), evidence.content_sha256(), {}};
  result.columns.reserve(evidence.fields_size());
  std::unordered_set<int32_t> fieldIds;
  std::unordered_set<std::string_view> dataColumns;
  std::unordered_set<std::string_view> deleteColumns;
  for (int i = 0; i < evidence.fields_size(); ++i) {
    const auto& field = evidence.fields(i);
    if (!field.GetReflection()->GetUnknownFields(field).empty() ||
        field.field_id() <= 0 || !fieldIds.insert(field.field_id()).second ||
        field.field_id() != file.equality_field_ids(i) || field.data_column() != file.equality_fields(i) ||
        !resource::boundedExactObjectField(field.data_column(), 1024) || javaBlank(field.data_column()) ||
        !resource::boundedExactObjectField(field.delete_column(), 1024) || javaBlank(field.delete_column()) ||
        !dataColumns.insert(field.data_column()).second || !deleteColumns.insert(field.delete_column()).second) {
      throw std::invalid_argument("Retained Iceberg equality dependency differs from its ordered physical keys");
    }
    result.columns.push_back({field.field_id(), field.data_column(), field.delete_column()});
  }
  return result;
}

namespace {

ExactSourceIdentity inspectIcebergDeleteCandidate(const DataSplit& original, bool mixed) {
  const auto& iceberg = original.file_detail().iceberg();
  if (!original.has_iceberg_exact_table_root() || original.has_paimon_exact_table_root() ||
      original.has_lance_exact_table_root() || !original.file_detail().index_eval_hints().empty() ||
      iceberg.delete_files().empty()) {
    throw std::invalid_argument("Expected a sealed Iceberg equality candidate");
  }
  const auto& receipt = requireSourceReceipt(original, "iceberg", "Invalid Iceberg equality base receipt");
  const auto exactCandidate = requireReceiptIdentity(original, receipt);
  // Reuse the original whole-file shape rules without accepting the dependent
  // candidate on the ordinary reader. No synthetic split leaves this function.
  auto base = original;
  base.mutable_file_detail()->mutable_iceberg()->clear_delete_files();
  base.set_split_id(identity(base, receipt));
  auto data = requireExactSourceIdentity(base);
  std::string_view previous;
  std::optional<uint64_t> dataRows;
  size_t equalityFiles = 0;
  for (const auto& file : iceberg.delete_files()) {
    if (!previous.empty() && previous >= file.opaque_location()) {
      throw std::invalid_argument("Iceberg delete dependencies are not in unique canonical order");
    }
    if (mixed && file.has_position_dependency()) {
      const auto position = requireIcebergPositionDependencyShape(original, file);
      if (dataRows && *dataRows != position.data_record_count) {
        throw std::invalid_argument("Iceberg position dependencies disagree on the original data row count");
      }
      dataRows = position.data_record_count;
    } else {
      (void)requireIcebergEqualityDependencyShape(original, file);
      ++equalityFiles;
    }
    previous = file.opaque_location();
  }
  if (equalityFiles == 0 || (mixed && !dataRows)) {
    throw std::invalid_argument("Iceberg mixed candidate requires both original delete dependency types");
  }
  data.read_name = exactCandidate;
  return data;
}

}  // namespace

ExactSourceIdentity inspectIcebergEqualityCandidate(const DataSplit& original) {
  return inspectIcebergDeleteCandidate(original, false);
}

ExactSourceIdentity inspectIcebergMixedCandidate(const DataSplit& original) {
  return inspectIcebergDeleteCandidate(original, true);
}

ExactSourceIdentity inspectExternalIcebergMixedCandidate(const DataSplit& original) {
  const auto& external = original.external_iceberg_read();
  const auto& receipt = original.exact_source_revision();
  const auto& id = external.registration_id();
  if (!original.has_external_iceberg_read() || !original.has_iceberg_exact_table_root() ||
      !known(external) || id.empty() || id.size() > 128 || external.registration_sha256().size() != 32 ||
      !std::all_of(id.begin(), id.end(), [](unsigned char c) {
        return (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '-' || c == '_';
      })) {
    throw std::invalid_argument("Invalid external Iceberg read owner");
  }
  const auto [ownerBucket, ownerKey] =
      resource::requireExactObjectLocation(receipt.provider(), external.external_root(), true);
  const auto [tableBucket, tableKey] =
      resource::requireExactObjectLocation(receipt.provider(), original.iceberg_exact_table_root(), true);
  if (ownerKey.empty() || ownerBucket != tableBucket ||
      !(ownerKey == tableKey || tableKey.starts_with(std::string(ownerKey) + "/"))) {
    throw std::invalid_argument("External Iceberg table root differs from its admitted root");
  }
  const auto originalId = requireReceiptIdentity(original, receipt);
  auto unmarked = original;
  unmarked.clear_external_iceberg_read();
  unmarked.set_split_id(identity(unmarked, receipt));
  auto selected = inspectIcebergMixedCandidate(unmarked);
  selected.read_name = originalId;
  selected.external_root = external.external_root();
  selected.external_registration_sha256 = external.registration_sha256();
  return selected;
}

ExactSourceIdentity requirePaimonManifestIdentity(const DataSplit& split) {
  const auto& system = split.file_detail().system_table();
  const auto& accepted = system.paimon_accepted_snapshot();
  const auto& revision = accepted.manifest_revision();
  const auto& context = system.paimon_files();
  const auto& uri = split.opaque_location();
  const auto prefix = accepted.table_root() +
      (context.has_partition_index() ? "/manifest/index-manifest-" : "/manifest/manifest-");
  if (system.kind() != SystemTableSplitDetail::PAIMON_ACCEPTED_FILES || !system.has_paimon_files() ||
      split.connector_id() != "paimon" || split.catalog().connector_provider() != "paimon" ||
      split.file_detail().file_format() != FILE_FORMAT_METADATA_AVRO || !known(accepted) || !known(system) ||
      !resource::validExactObjectRevisionEnvelope(revision) || revision.provider() != ExactObjectRevisionRef::PROVIDER_S3 ||
      split.start_offset() != 0 || split.length() == 0 || split.length() > 64 * 1024 * 1024 ||
      split.length() != revision.size_bytes() || !uri.starts_with(prefix) || uri.size() <= prefix.size() ||
      uri.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-", prefix.size()) !=
          std::string::npos || split.data_object_id() != "paimon-manifest:" + hex(digest(system.SerializeAsString()))) {
    throw std::invalid_argument("Invalid exact accepted Paimon manifest");
  }
  const auto [bucket, key] = resource::requireExactObjectLocation(revision.provider(), uri, false);
  (void)bucket;
  if (key != revision.object_key()) throw std::invalid_argument("Paimon manifest version names another object");
  const auto original = split.connector_id() + '\0' + split.source_id() + '\0' + split.source_snapshot() +
      '\0' + split.data_object_id() + '\0' + uri + '\0' + "0" + '\0' + std::to_string(split.length());
  if (split.split_id() != hex(digest(original))) {
    throw std::invalid_argument("Paimon manifest differs from its original split identity");
  }
  return {revision.provider(), uri, revision.object_key(), revision.version_id(), revision.scope_sha256(),
      split.catalog().SerializeAsString(), split.split_id(), revision.size_bytes(), accepted.table_root(), true};
}

ExactSourceIdentity requirePaimonExactDeletionVectorIdentity(const DataSplit& split) {
  if (!split.has_paimon_exact_table_root() || !isPaimonMow(split)
      || !hasPaimonExactDeletionVector(split)) unsupportedPaimonMow();
  const auto original = inspectPaimonExactSourceIdentity(split);
  const auto& vector = split.file_detail().physical_file_scan().deletion_vector();
  const auto& receipt = vector.exact_revision();
  return {receipt.provider(), vector.opaque_location(), receipt.object_key(), receipt.version_id(),
      receipt.scope_sha256(), split.catalog().SerializeAsString(), original + ":deletion-vector",
      receipt.size_bytes(), split.paimon_exact_table_root(), true};
}

std::shared_ptr<const ExactPaimonMorReadContext> ExactPaimonMorReadContext::fromOriginal(
    const DataSplit& split, std::shared_ptr<const ObjectStoreExecutionBinding> storage,
    const std::string& tenant, uint64_t deadlineEpochMs) {
  if (!storage || deadlineEpochMs == 0) unsupportedPaimonMor();
  auto members = requirePaimonMorMembers(split);
  // The exact original member set is validated against the same local
  // storage binding before any provider is constructed.
  for (const auto& member : members) {
    (void)requireExactSourceStorageRoute(member, *storage, tenant);
  }
  std::vector<std::optional<Vector>> vectors(members.size());
  size_t ordinal = 0;
  for (const auto& level : split.file_detail().paimon().lsm_levels()) {
    for (const auto& file : level.files()) {
      if (file.scan().has_deletion_vector()) {
        const auto& vector = file.scan().deletion_vector();
        const auto& revision = vector.exact_revision();
        const auto& data = members.at(ordinal);
        ExactSourceIdentity source{revision.provider(), vector.opaque_location(), revision.object_key(),
            revision.version_id(), revision.scope_sha256(), data.catalog, data.read_name + ":deletion-vector",
            revision.size_bytes(), split.paimon_exact_table_root(), true};
        (void)requireExactSourceStorageRoute(source, *storage, tenant);
        vectors.at(ordinal) = Vector{std::move(source), vector};
      }
      ++ordinal;
    }
  }
  return std::shared_ptr<const ExactPaimonMorReadContext>(
      new ExactPaimonMorReadContext(std::move(members), std::move(vectors), std::move(storage), deadlineEpochMs));
}

ExactPaimonMorReadContext::ExactPaimonMorReadContext(std::vector<ExactSourceIdentity> members,
    std::vector<std::optional<Vector>> vectors, std::shared_ptr<const ObjectStoreExecutionBinding> storage,
    uint64_t deadlineEpochMs)
    : members_(std::move(members)), vectors_(std::move(vectors)), storage_(std::move(storage)),
      deadline_epoch_ms_(deadlineEpochMs) {}

const ExactSourceIdentity* ExactPaimonMorReadContext::vectorFor(
    size_t ordinal, const DeletionVectorReference* reference) const {
  const auto& original = vectors_.at(ordinal);
  if (!original && !reference) return nullptr;
  if (!original || !reference || !sameShape(original->reference, *reference)) unsupportedPaimonMor();
  return &original->source;
}

std::shared_ptr<const ExactIcebergEqualityReadContext> ExactIcebergEqualityReadContext::fromOriginal(
    const DataSplit& split, std::shared_ptr<const ObjectStoreExecutionBinding> storage, const std::string& tenant,
    uint64_t deadlineEpochMs, std::string_view originalTaskDigest, size_t dependentSplits) {
  if (!storage || !storage->has_qualified_iceberg_equality_read() || deadlineEpochMs == 0 ||
      originalTaskDigest.size() != 32 || dependentSplits == 0) {
    throw std::invalid_argument("Iceberg equality read requires its original admitted Worker task");
  }
  const auto& marker = storage->qualified_iceberg_equality_read();
  const auto& deletes = split.file_detail().iceberg().delete_files();
  const bool mixed = std::any_of(deletes.begin(), deletes.end(),
      [](const auto& file) { return file.has_position_dependency(); });
  if (mixed && (!marker.has_maximum_decoded_position_rows() || marker.maximum_decoded_position_rows() == 0)) {
    throw std::invalid_argument("Retained position dependency requires its independently admitted mixed reader");
  }
  auto data = split.has_external_iceberg_read() ? inspectExternalIcebergMixedCandidate(split)
      : (mixed ? inspectIcebergMixedCandidate(split) : inspectIcebergEqualityCandidate(split));
  if ((!data.external_root.empty() && data.provider != ExactObjectRevisionRef::PROVIDER_OSS) ||
      marker.external_registration_sha256() != data.external_registration_sha256 ||
      !known(marker) || marker.task_sha256().size() != originalTaskDigest.size() ||
      CRYPTO_memcmp(marker.task_sha256().data(), originalTaskDigest.data(), originalTaskDigest.size()) != 0 ||
      marker.scope_sha256() != data.scope_sha256 || marker.maximum_decoded_keys() < dependentSplits ||
      marker.maximum_encoded_key_bytes() < dependentSplits ||
      marker.maximum_decoded_keys() > std::numeric_limits<size_t>::max() ||
      marker.maximum_encoded_key_bytes() > std::numeric_limits<size_t>::max()) {
    throw std::invalid_argument("Iceberg equality read differs from its original Worker-local binding");
  }
  (void)requireExactSourceStorageRoute(data, *storage, tenant);
  std::vector<ExactSourceIdentity> dependencies;
  dependencies.reserve(deletes.size());
  for (const auto& file : deletes) {
    const bool positional = file.has_position_dependency();
    const auto& revision = positional ? file.position_dependency().original_revision()
                                      : file.equality_dependency().original_revision();
    ExactSourceIdentity identity{data.provider, file.opaque_location(), revision.object_key(),
        revision.version_id(), data.scope_sha256, data.catalog,
        data.read_name + (positional ? ":position:" : ":equality:") + std::to_string(dependencies.size()),
        revision.size_bytes(), data.table_root, false, data.external_root, data.external_registration_sha256};
    (void)requireExactSourceStorageRoute(identity, *storage, tenant);
    dependencies.push_back(std::move(identity));
  }
  return std::shared_ptr<const ExactIcebergEqualityReadContext>(
      new ExactIcebergEqualityReadContext(std::move(data), std::move(dependencies),
          std::move(storage), deadlineEpochMs, dependentSplits));
}

ExactIcebergEqualityReadContext::ExactIcebergEqualityReadContext(ExactSourceIdentity data,
    std::vector<ExactSourceIdentity> dependencies, std::shared_ptr<const ObjectStoreExecutionBinding> storage,
    uint64_t deadlineEpochMs, size_t dependentSplits)
    : data_(std::move(data)), dependencies_(std::move(dependencies)), storage_(std::move(storage)),
      deadline_epoch_ms_(deadlineEpochMs), dependent_splits_(dependentSplits) {}

resource::ExactObjectRoute requireExactSourceStorageRoute(const ExactSourceIdentity& source,
    const ObjectStoreExecutionBinding& storage, const std::string& tenant) {
  using Profile = resource::ExactObjectRouteProfile;
  const bool externalPaimon = source.paimon && !source.external_root.empty();
  const auto& local = storage.qualified_external_paimon_read();
  if (externalPaimon != storage.has_qualified_external_paimon_read() ||
      (externalPaimon && (local.registration_sha256() != source.external_registration_sha256 ||
          local.closure_sha256() != source.external_closure_sha256 || local.scope_sha256() != source.scope_sha256 ||
          source.external_closure_sha256.size() != 32 || local.task_sha256().size() != 32))) {
    throw std::invalid_argument("External Paimon file differs from the local original Worker read");
  }
  if (!source.external_root.empty()) {
    if (source.external_registration_sha256.size() != 32 || source.table_root.empty()) {
      throw std::invalid_argument("External Iceberg original receipt lacks its registration identity");
    }
    const auto [tableBucket, tablePrefix] =
        resource::requireExactObjectLocation(source.provider, source.table_root, true);
    const auto [objectBucket, key] = resource::requireExactObjectLocation(source.provider, source.uri, false);
    const auto [rootBucket, rootPrefix] =
        resource::requireExactObjectLocation(source.provider, source.external_root, true);
    if (tableBucket != objectBucket || tablePrefix.empty() || !key.starts_with(std::string(tablePrefix) + "/") ||
        (externalPaimon && (rootBucket != tableBucket || rootPrefix.empty() ||
            !tablePrefix.starts_with(std::string(rootPrefix) + "/")))) {
      throw std::invalid_argument("External Iceberg object escapes its original table");
    }
    return resource::requireExactObjectRoute({source.provider, source.uri, source.object_key,
        source.scope_sha256, source.catalog, source.external_root,
        externalPaimon ? Profile::PaimonExternalRead : Profile::IcebergExternalRead}, storage, tenant);
  }
  if (!source.external_registration_sha256.empty()) {
    throw std::invalid_argument("External Iceberg registration lacks its original route");
  }
  return resource::requireExactObjectRoute({source.provider, source.uri, source.object_key,
      source.scope_sha256, source.catalog, source.table_root,
      source.table_root.empty() ? Profile::OrdinarySource
          : (source.paimon ? Profile::PaimonRetainedSource : Profile::IcebergWarehouse)}, storage, tenant);
}

}  // namespace pangrova::split
