#pragma once

#include "engine/split/RetrievalCandidateRows.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace facebook::velox::config {
class ConfigBase;
}

namespace pangrova::protocol::v2 {
class DeletionVectorReference;
class IndexEvalHintDetail;
}  // namespace pangrova::protocol::v2

namespace pangrova::lance { struct SelectedLanceReadUnit; }

namespace pangrova::split {

struct ExactSourceReadContext;
class ExactPaimonMorReadContext;
class ExactIcebergEqualityReadContext;

// File format for data files. Mirrors proto FileFormat enum.
enum class FileFormatType : uint8_t {
  PARQUET = 0,
  ORC = 1,
  LANCE = 2,
  METADATA_JSON = 3,
  METADATA_DIRECTORY = 4,
  METADATA_AVRO = 5,
};

// Convert FileFormatType to string for logging/error messages.
inline const char* fileFormatName(FileFormatType fmt) {
  switch (fmt) {
    case FileFormatType::PARQUET: return "parquet";
    case FileFormatType::ORC: return "orc";
    case FileFormatType::LANCE: return "lance";
    case FileFormatType::METADATA_JSON: return "metadata_json";
    case FileFormatType::METADATA_DIRECTORY: return "metadata_directory";
    case FileFormatType::METADATA_AVRO: return "metadata_avro";
  }
  return "parquet";
}

// Shape-checked Iceberg evidence. Nothing here grants provider access.
struct IcebergEqualityPhysicalColumn {
  int32_t field_id;
  std::string data_column;
  std::string delete_column;

  bool operator==(const IcebergEqualityPhysicalColumn&) const = default;
};

struct IcebergEqualityDependencyConfig {
  // Retain the exact typed revision envelope, including provider and scope.
  std::string original_revision_wire;
  std::string content_sha256;
  std::vector<IcebergEqualityPhysicalColumn> columns;

  bool operator==(const IcebergEqualityDependencyConfig&) const = default;
};

struct IcebergPositionDependencyConfig {
  std::string original_revision_wire;
  std::string content_sha256;
  uint64_t data_record_count;

  bool operator==(const IcebergPositionDependencyConfig&) const = default;
};

// Delete file descriptor for Iceberg splits.
struct DeleteFileConfig {
  std::string file_path;
  std::string delete_type;  // "position", "equality", or "deletion_vector"
  std::vector<std::string> equality_fields;
  int64_t record_count = 0;
  int64_t data_sequence_number = 0;
  // Deletion vector file path for Iceberg v3 / Paimon MOW DV support.
  // Only populated when delete_type == "deletion_vector".
  std::string dv_file_path;
  std::vector<int32_t> equality_field_ids;
  std::optional<IcebergEqualityDependencyConfig> retained_equality;
  std::optional<IcebergPositionDependencyConfig> retained_position;

  bool operator==(const DeleteFileConfig&) const = default;
};

// Iceberg-specific split configuration.
struct IcebergConfig {
  int64_t snapshot_id = 0;
  int64_t data_file_size_bytes = 0;
  int64_t data_sequence_number = 0;
  int spec_id = 0;
  std::string content;  // "DATA", "POSITION_DELETES", "EQUALITY_DELETES"
  std::string read_mode;  // "FULL", "INCREMENTAL", or "TIME_TRAVEL"
  int64_t from_snapshot_id = 0;
  int64_t to_snapshot_id = 0;
  std::vector<DeleteFileConfig> delete_files;
};

enum class SystemTableKind : uint8_t {
  ICEBERG_SNAPSHOTS,
  ICEBERG_HISTORY,
  PAIMON_SNAPSHOTS,
  PAIMON_TAGS,
  PAIMON_OPTIONS,
  PAIMON_SCHEMAS,
  PAIMON_BRANCHES,
  ICEBERG_MANIFESTS,
  ICEBERG_FILES,
  ICEBERG_ENTRIES,
  ICEBERG_REFS,
  PAIMON_FILES,
  PAIMON_ACCEPTED_SNAPSHOT,
};

struct IcebergManifestPartitionField {
  std::string transform;
  std::string result_type;
  int32_t field_id = 0;
  std::string name;
};

struct IcebergMetricField {
  int32_t id;
  std::string name;
  std::string type;
};

struct IcebergManifestPartitionSpec {
  int32_t spec_id = 0;
  std::vector<IcebergManifestPartitionField> fields;
};

struct ColumnMappingConfig {
  int source_id = 0;
  int target_id = 0;
  std::string source_name;
  std::string target_name;
  std::string default_value;
};

struct TypePromotionConfig {
  int field_id = 0;
  std::string source_type;
  std::string target_type;
  std::string column_name;
};

struct PhysicalFileConfig {
  std::string file_path;
  FileFormatType file_format = FileFormatType::PARQUET;
  uint64_t file_size = 0;
  std::string lance_read_unit;  // Encoded read unit for the Lance C FFI.
  std::shared_ptr<const protocol::v2::DeletionVectorReference> deletion_vector;
  uint64_t min_sequence_number = 0;
  uint64_t max_sequence_number = 0;
  std::vector<ColumnMappingConfig> column_mappings;
  std::vector<TypePromotionConfig> type_promotions;
};

// Every LSM file keeps its own physical format, immutable size and row domain.
struct LsmLevelConfig {
  int level = 0;
  std::vector<PhysicalFileConfig> files;
  int64_t total_record_count = 0;
};

// Paimon-specific split configuration.
struct PaimonConfig {
  std::string merge_engine;  // "deduplicate", "partial_update", etc.
  bool changelog_mode = false;
  std::vector<std::string> primary_keys;
  int bucket_id = -1;
  int64_t snapshot_id = 0;
  int64_t from_snapshot_id = 0;
  int64_t to_snapshot_id = 0;
  std::string read_mode;  // "FULL" or "INCREMENTAL"
  std::string changelog_producer;
  std::vector<LsmLevelConfig> lsm_levels;
  // MOW (Merge-On-Write) deletion vector fields.
  bool deletion_vectors_enabled = false;
  // MOR merge control: false = COW / read-optimized (skip merge).
  bool needs_merge = false;
  bool ignore_delete = false;
  bool remove_record_on_delete = false;
  // Sequence column for ordering during merge.
  std::string sequence_column;
  // Aggregation merge engine: column name → aggregation function mapping.
  std::unordered_map<std::string, std::string> aggregation_specs;
  // Paimon partition column values.
  std::unordered_map<std::string, std::string> partition_values;
};

// Execution-facing split after validation of the canonical task.
struct SplitConfig {
  std::string split_id;
  std::string connector_id;  // "iceberg" or "paimon"
  std::string table_name;    // Logical table name for split routing in multi-table joins.
  std::string source_snapshot;  // Immutable table snapshot pinned by the query.
  std::string data_object_id;   // Stable object identity within source_snapshot.
  // Original snapshot member and the Worker-local lease chosen during admission.
  std::shared_ptr<const ExactSourceReadContext> exact_source;
  std::shared_ptr<const ExactIcebergEqualityReadContext> exact_iceberg_equality;
  // Whole original merge-group context is shared across its actual members.
  // Only the merge reader selects a process-local ordinal of that group.
  std::shared_ptr<const ExactPaimonMorReadContext> exact_paimon_mor;
  std::optional<size_t> exact_paimon_member;
  // JNI-local catalog credentials.
  std::string storage_binding;
  std::shared_ptr<const facebook::velox::config::ConfigBase> file_system_config;
  // Only Lance's C FFI needs a serialized read unit.
  std::string lance_read_unit;
  // Only the independently qualified process-local original task assembler
  // can bind this value. The ordinary wire parser leaves it absent.
  std::shared_ptr<const lance::SelectedLanceReadUnit> selected_lance;
  // Only the admitted JNI parser sets this after the original task and selection seal are both checked.
  bool selected_scalar_qualified = false;
  bool selected_official_index_qualified = false;
  bool selected_realtime_history_qualified = false;
  bool selected_oss_qualified = false;
  bool selected_oss_tensor_qualified = false;
  // Derived from the exact locally qualified selected split; not client authorization.
  std::string official_read_intent;
  std::shared_ptr<const std::vector<protocol::v2::IndexEvalHintDetail>> index_hints;
  std::shared_ptr<const protocol::v2::DeletionVectorReference> deletion_vector;
  bool physical_lance_file = false;
  std::string file_path;
  FileFormatType file_format = FileFormatType::PARQUET;
  int64_t start_offset = 0;
  int64_t length = 0;
  // Worker-local qualified input; public network splits cannot set this pin.
  std::string expected_file_sha256;

  // Partition column values (shared by Iceberg; Paimon uses PaimonConfig.partition_values).
  std::unordered_map<std::string, std::string> partition_values;

  // Typed connector configuration consumed by reader factories.
  std::optional<IcebergConfig> iceberg;
  std::optional<PaimonConfig> paimon;
  std::optional<SystemTableKind> system_table;
  uint64_t system_table_snapshot_id = 0;
  std::string system_table_object_sha256;
  std::string system_table_tag_name;
  std::string system_table_paimon_files_context;
  std::string system_table_paimon_accepted_fingerprint;
  std::string system_table_paimon_accepted_json;
  std::optional<uint64_t> system_table_schema_id;
  std::string system_table_branch_name;
  int64_t system_table_directory_mtime_ms = 0;
  uint64_t system_table_directory_device = 0;
  uint64_t system_table_directory_inode = 0;
  int32_t system_table_directory_zone_offset_seconds = 0;
  int32_t system_table_iceberg_format_version = 0;
  uint64_t system_table_iceberg_snapshot_sequence_number = 0;
  std::vector<IcebergManifestPartitionSpec> system_table_iceberg_partition_specs;
  std::vector<IcebergMetricField> system_table_iceberg_metric_fields;
  std::string system_table_iceberg_manifest_list_uri;
  uint64_t system_table_iceberg_manifest_list_length = 0;
  std::string system_table_iceberg_manifest_list_sha256;
  int32_t system_table_iceberg_child_spec_id = 0;
  int32_t system_table_iceberg_child_content = 0;

  // Schema evolution
  std::vector<ColumnMappingConfig> column_mappings;
  std::vector<TypePromotionConfig> type_promotions;

  // Subfield pruning: when non-empty, only the listed subfields of nested
  // columns (STRUCT/MAP/ARRAY) are materialized by the reader. Format:
  // top-level column name → list of required subfield paths (dot-separated).
  // Empty map means read all subfields (no pruning).
  std::unordered_map<std::string, std::vector<std::string>> required_subfields;

  // Native retrieval may bind a source-object-scoped set of physical row
  // positions. A non-null selection distinguishes an empty ANN result
  // (scan no rows) from an ordinary exact scan (no filter).
  std::shared_ptr<const RetrievalCandidateRows> retrieval_candidates;

  // Copied from the admitted task alongside the Worker-local ordinary vector route.
  uint64_t paimon_vector_deadline_epoch_ms = 0;
};

}  // namespace pangrova::split
