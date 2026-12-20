// PangrovaVeloxConnector: Pangrova's Velox Connector and DataSource implementation.
// Uses Velox native readers (ParquetReader/DwrfReader) for zero-conversion
// data reading. Supports predicate pushdown via RowReaderOptions for row
// group statistics-based pruning. Iceberg delete filter is applied as
// post-processing on RowVector + SelectivityVector level.
#include "engine/velox/connector/PangrovaVeloxConnector.h"
#include "engine/resource/TaskBudgetReadFile.h"
#include "engine/resource/OrdinaryObjectRangeReader.h"
#include "lance/SelectedLanceTaskFactory.h"
#include "engine/resource/ExactSourceReadFile.h"
#include "engine/resource/TaskReadBuffer.h"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cmath>
#include <limits>
#include <stdexcept>
#include <string_view>
#include <unordered_map>

// Structured logging for predicate pushdown observability.
#include "engine/observability/PangrovaLog.h"

// Centralized feature detection — single source of truth for optional
// Velox component availability. Do NOT redefine these macros locally.
#include "engine/compat/NativeFeatureDetection.h"

#include "engine/split/PathUtils.h"
#include "engine/split/CopyFileCache.h"
#include "engine/delete/io/DeleteFileReader.h"
#include "engine/delete/EqualityDeleteKeyBudget.h"
#include "engine/delete/RowDeleteFilterFactory.h"
#include "engine/delete/DeletionVectorRowFilter.h"
#include "engine/delete/PaimonSnapshotDeletionFilter.h"
#include "engine/delete/io/DeletionVectorReader.h"
#include "engine/executor/NativeUnsupportedFeatureException.h"
#include "engine/velox/connector/PangrovaTableHandle.h"
#include "engine/velox/connector/ColumnAssignmentDataSource.h"
#include "engine/velox/connector/PartitionColumnInjector.h"
#include "engine/velox/connector/SchemaEvolution.h"
#include "engine/velox/connector/PhysicalFileSchema.h"
#include "engine/velox/connector/PhysicalRowIndexProjection.h"
#include "engine/velox/connector/SourceObjectIdentityInjector.h"
#include "engine/velox/connector/DynamicFilterEvaluator.h"
#include "engine/velox/filter/PendingFilterRegistry.h"
#include "engine/velox/runtime/NativeEngineLifecycle.h"
#include "velox/common/memory/MemoryPool.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/LazyVector.h"
#include "velox/vector/SelectivityVector.h"

#if PANGROVA_HAS_VELOX_DWIO
#include "velox/common/file/File.h"
#include "velox/common/file/FileSystems.h"
#if PANGROVA_HAS_CACHED_BUFFERED_INPUT && PANGROVA_HAS_VELOX_ASYNC_CACHE
#include "velox/common/caching/FileIds.h"
#endif
#include "velox/dwio/common/Options.h"
#include "velox/dwio/common/ReaderFactory.h"
#include "velox/dwio/common/ScanSpec.h"
#if __has_include("velox/dwio/parquet/reader/ParquetReader.h") && __has_include(<thrift/TApplicationException.h>)
#include "velox/dwio/parquet/reader/ParquetReader.h"
#define PANGROVA_HAS_VELOX_PARQUET_READER 1
#else
#define PANGROVA_HAS_VELOX_PARQUET_READER 0
#endif
#if __has_include("velox/dwio/dwrf/reader/DwrfReader.h") && __has_include("velox/dwio/dwrf/proto/dwrf_proto.pb.h")
#include "velox/dwio/dwrf/reader/DwrfReader.h"
#define PANGROVA_HAS_VELOX_DWRF_READER 1
#else
#define PANGROVA_HAS_VELOX_DWRF_READER 0
#endif
#endif

// Velox filter types for SubfieldFilter decomposition.
#include "velox/type/Filter.h"
#include "velox/core/Expressions.h"
#include "engine/velox/connector/FilterDecomposer.h"

namespace pangrova::velox {

namespace {

// Apply a member's physical deletions before schema evolution and key merge.
// A fully retired batch is skipped by the caller and never signals file EOF.
facebook::velox::RowVectorPtr visibleMergeRows(const facebook::velox::RowVectorPtr& batch,
    const delete_filter::RowDeleteFilter& deletion, int64_t first,
    facebook::velox::memory::MemoryPool* pool) {
  facebook::velox::SelectivityVector rows(batch->size());
  deletion.apply(*batch, rows, first);
  const auto count = rows.countSelected();
  if (count == 0) return nullptr;
  if (count == batch->size()) return batch;
  auto indices = facebook::velox::allocateIndices(count, pool);
  auto* raw = indices->asMutable<facebook::velox::vector_size_t>();
  facebook::velox::vector_size_t next = 0;
  rows.applyToSelected([&](auto row) { raw[next++] = row; });
  auto children = batch->children();
  for (auto& child : children) child = facebook::velox::BaseVector::wrapInDictionary(nullptr, indices, count, child);
  return std::make_shared<facebook::velox::RowVector>(pool, batch->type(), nullptr, count, std::move(children));
}

class LanceMergeBatchReader final : public merge::RowReaderWrapper {
 public:
  LanceMergeBatchReader(std::unique_ptr<pangrova::lance::LanceBatchReader> reader,
      std::unique_ptr<delete_filter::RowDeleteFilter> deletion, merge::MergeCheckpoint checkpoint)
      : reader_(std::move(reader)), deletion_(std::move(deletion)), checkpoint_(std::move(checkpoint)) {}
  facebook::velox::RowVectorPtr next(uint64_t size,
      facebook::velox::memory::MemoryPool* pool) override {
    while (reader_->hasNext()) {
      checkpoint_();
      auto batch = reader_->next(size);
      checkpoint_();
      if (!batch || !deletion_) return batch;
      auto visible = visibleMergeRows(batch, *deletion_, static_cast<int64_t>(reader_->lastBatchRowStart()), pool);
      if (visible) return visible;
    }
    return nullptr;
  }
  bool hasNext() const override { return reader_->hasNext(); }
 private:
  std::unique_ptr<pangrova::lance::LanceBatchReader> reader_;
  std::unique_ptr<delete_filter::RowDeleteFilter> deletion_;
  merge::MergeCheckpoint checkpoint_;
};

// Determine Velox file format from split config enum.
#if PANGROVA_HAS_VELOX_DWIO
facebook::velox::dwio::common::FileFormat resolveFileFormat(
    split::FileFormatType format) {
  switch (format) {
    case split::FileFormatType::PARQUET:
      return facebook::velox::dwio::common::FileFormat::PARQUET;
    case split::FileFormatType::ORC:
      // Velox's orc::OrcReaderFactory::createReader delegates to
      // DwrfReader::create, so it cannot read Apache ORC. Mapping ORC to DWRF
      // here silently handed Apache ORC files to a DWRF parser. Reject until a
      // real Apache ORC reader is linked.
      throw pangrova::executor::NativeUnsupportedFeatureException(
          "file_format:apache_orc", "orc",
          "Apache ORC is not readable: the linked Velox ORC factory delegates to "
          "DWRF. Convert the table to Parquet.");
    case split::FileFormatType::LANCE:
      throw pangrova::executor::NativeUnsupportedFeatureException(
          "file_format:lance_via_dwio", "lance",
          "Lance files use LanceBatchReader, not Velox DWIO");
    case split::FileFormatType::METADATA_JSON:
      throw pangrova::executor::NativeUnsupportedFeatureException(
          "file_format:metadata_json_via_dwio", "metadata_json",
          "Metadata tables use the Native metadata reader, not Velox DWIO");
    case split::FileFormatType::METADATA_DIRECTORY:
      throw pangrova::executor::NativeUnsupportedFeatureException(
          "file_format:metadata_directory_via_dwio", "metadata_directory",
          "Directory metadata uses the Native branch reader, not Velox DWIO");
    case split::FileFormatType::METADATA_AVRO:
      throw pangrova::executor::NativeUnsupportedFeatureException(
          "file_format:metadata_avro_via_dwio", "metadata_avro",
          "Iceberg manifest metadata uses the Native Avro reader, not Velox DWIO");
  }
  throw pangrova::executor::NativeUnsupportedFeatureException(
      "file_format:unknown", "unknown", "");
}
#endif

}  // namespace

// --- VeloxBatchReader ---

#if PANGROVA_HAS_VELOX_DWIO
VeloxBatchReader::VeloxBatchReader(
    std::unique_ptr<facebook::velox::dwio::common::Reader> reader,
    std::unique_ptr<facebook::velox::dwio::common::RowReader> rowReader,
    facebook::velox::RowTypePtr outputType,
    std::unique_ptr<ParquetUuidReadPlan> uuidReadPlan,
    std::unique_ptr<delete_filter::RowDeleteFilter> deletion,
    merge::MergeCheckpoint checkpoint)
    : reader_(std::move(reader)),
      row_reader_(std::move(rowReader)),
      output_type_(std::move(outputType)),
      uuid_read_plan_(std::move(uuidReadPlan)),
      deletion_(std::move(deletion)),
      checkpoint_(std::move(checkpoint)) {}
#endif

facebook::velox::RowVectorPtr VeloxBatchReader::next(
    uint64_t size,
    facebook::velox::memory::MemoryPool* pool) {
#if PANGROVA_HAS_VELOX_DWIO
  if (exhausted_ || !row_reader_) {
    return nullptr;
  }
  for (;;) {
    if (checkpoint_) checkpoint_();
    const auto first = deletion_ ? row_reader_->nextRowNumber() : 0;
    auto result = facebook::velox::BaseVector::create(
        uuid_read_plan_ ? uuid_read_plan_->physicalType() : output_type_, 0, pool);
    const uint64_t rowsRead = row_reader_->next(size, result);
    if (checkpoint_) checkpoint_();
    if (rowsRead == 0) {
      if (deletion_ && reader_->numberOfRows() != next_physical_row_) {
        throw std::runtime_error("Paimon Parquet merge ended before its complete physical row domain");
      }
      exhausted_ = true;
      return nullptr;
    }
    auto batch = std::dynamic_pointer_cast<facebook::velox::RowVector>(result);
    if (!batch) throw std::runtime_error("Paimon merge requires a physical row vector");
    if (uuid_read_plan_) batch = uuid_read_plan_->convert(batch);
    if (deletion_) {
      const auto physicalRows = reader_->numberOfRows();
      if (!physicalRows || first < 0 || static_cast<uint64_t>(first) != next_physical_row_ ||
          rowsRead != static_cast<uint64_t>(batch->size()) || next_physical_row_ > *physicalRows ||
          rowsRead > *physicalRows - next_physical_row_) {
        throw std::runtime_error("Paimon deletion vector requires contiguous physical Parquet rows");
      }
      next_physical_row_ += rowsRead;
      batch = visibleMergeRows(batch, *deletion_, first, pool);
      if (!batch) continue;
    }
    // The merge heap can advance this file before copying a winning row.
    // DWIO lazy loaders only own the current read. Resolve the surviving rows now.
    facebook::velox::LazyVector::ensureLoadedRows(batch, facebook::velox::SelectivityVector(batch->size()));
    if (checkpoint_) checkpoint_();
    return batch;
  }
#else
  return nullptr;
#endif
}

bool VeloxBatchReader::hasNext() const {
  return !exhausted_;
}

// --- PangrovaVeloxDataSource ---

PangrovaVeloxDataSource::PangrovaVeloxDataSource(
    facebook::velox::memory::MemoryPool* pool,
    const facebook::velox::RowTypePtr& outputType,
    const facebook::velox::RowTypePtr& scanSchema,
    const std::string& taskId,
    const std::string& planNodeId,
    std::shared_ptr<const facebook::velox::core::ITypedExpr> remainingFilter,
    int64_t preferredOutputBatchBytes,
    int64_t eagerFirstStripeThresholdBytes,
    facebook::velox::core::ExpressionEvaluator* expressionEvaluator,
    std::shared_ptr<const facebook::velox::config::ConfigBase> fileSystemConfig,
    resource::ScopedSourceReaderFactory scopedSourceReaderFactory)
    : file_system_config_(std::move(fileSystemConfig)),
      scoped_source_reader_factory_(std::move(scopedSourceReaderFactory)),
      pool_(pool),
      output_type_(outputType),
      scan_schema_(scanSchema),
      eager_first_stripe_threshold_bytes_(eagerFirstStripeThresholdBytes),
      task_id_(taskId),
      plan_node_id_(planNodeId),
      remaining_filter_(std::move(remainingFilter)),
      expression_evaluator_(expressionEvaluator) {
  if (!scan_schema_) throw std::invalid_argument("Native scan requires its canonical logical base schema");
  // Compute initial adaptive batch size from output schema column widths,
  // using the operator-level preferred output batch bytes as the target.
  batch_sizer_.computeOptimalBatchSize(output_type_, preferredOutputBatchBytes);
}

void PangrovaVeloxDataSource::addSplit(
    std::shared_ptr<facebook::velox::connector::ConnectorSplit> split) {
  auto pangrovaSplit =
      std::dynamic_pointer_cast<PangrovaConnectorSplit>(split);
  if (!pangrovaSplit) {
    throw std::invalid_argument("Native source requires its bound connector split");
  }

  const auto& splitConfig = pangrovaSplit->splitConfig;
  if (static_cast<bool>(splitConfig.selected_lance) != static_cast<bool>(pangrovaSplit->selectedTask) ||
      (splitConfig.selected_lance && (splitConfig.file_format != split::FileFormatType::LANCE ||
          splitConfig.physical_lance_file || splitConfig.system_table || splitConfig.paimon ||
          splitConfig.iceberg || splitConfig.deletion_vector || splitConfig.retrieval_candidates ||
          splitConfig.index_hints))) {
    throw std::invalid_argument("Native selected split requires its original task factory");
  }

  const bool physical_identity_requested =
      output_type_->containsChild(kPhysicalRowPositionColumnName) ||
      output_type_->containsChild(kSourceObjectIdColumnName);

  if ((splitConfig.retrieval_candidates || physical_identity_requested) &&
      splitConfig.paimon.has_value() && splitConfig.paimon->needs_merge) {
    throw std::runtime_error(
        "Physical source identity cannot follow a merge of distinct physical objects");
  }

  // Store file path for structured logging.
  current_file_path_ = splitConfig.file_path;

  // Populate partition values, schema evolution, delete filters,
  // changelog mode flag, and Paimon deletion vectors.
  prepareSplitState(splitConfig);
  receivePendingDynamicFilters();

  // Reset merge reader from any previous split.
  merge_reader_.reset();
  metadata_reader_.reset();
  paimon_files_reader_.reset();
  iceberg_manifest_reader_.reset();
  iceberg_file_reader_.reset();
  paimon_snapshot_reader_.reset();
  paimon_branch_reader_.reset();
  lance_reader_.reset();
#if PANGROVA_HAS_VELOX_DWIO
  velox_row_reader_.reset();
  velox_reader_.reset();
  active_reader_scan_spec_.reset();
  active_reader_filter_channels_.clear();
  reader_filter_cursor_ = 0;
  reader_join_generation_ = 0;
  reader_has_scanned_rows_ = false;
#endif

  // Reset batch calibration for the new split — different files may have
  // different actual row widths (e.g., different VARCHAR lengths).
  batch_sizer_.beginSplit();

  if (splitConfig.system_table.has_value()) {
    const MetadataReadContext reads(read_budget_, cancellation_token_, splitConfig.file_system_config,
        pool_ ? pool_->shared_from_this() : nullptr);
    if (*splitConfig.system_table == split::SystemTableKind::ICEBERG_MANIFESTS) {
      if (splitConfig.file_format != split::FileFormatType::METADATA_AVRO) {
        throw std::runtime_error("Iceberg manifests split requires metadata Avro format");
      }
      IcebergManifestListReadUnit unit{
          {splitConfig.file_path, static_cast<uint64_t>(splitConfig.length), splitConfig.system_table_object_sha256},
          splitConfig.system_table_snapshot_id, splitConfig.system_table_iceberg_snapshot_sequence_number,
          splitConfig.system_table_iceberg_format_version, splitConfig.system_table_iceberg_partition_specs};
      iceberg_manifest_reader_ = std::make_unique<IcebergManifestListReader>(unit, output_type_, pool_, reads);
    } else if (*splitConfig.system_table == split::SystemTableKind::ICEBERG_FILES ||
        *splitConfig.system_table == split::SystemTableKind::ICEBERG_ENTRIES) {
      if (splitConfig.file_format != split::FileFormatType::METADATA_AVRO) {
        throw std::runtime_error("Iceberg files split requires metadata Avro format");
      }
      IcebergManifestEntryReadUnit unit{
          {splitConfig.file_path, static_cast<uint64_t>(splitConfig.length), splitConfig.system_table_object_sha256},
          {splitConfig.system_table_iceberg_manifest_list_uri, splitConfig.system_table_iceberg_manifest_list_length,
           splitConfig.system_table_iceberg_manifest_list_sha256},
          splitConfig.system_table_snapshot_id, splitConfig.system_table_iceberg_snapshot_sequence_number,
          splitConfig.system_table_iceberg_format_version, splitConfig.system_table_iceberg_child_spec_id,
          splitConfig.system_table_iceberg_child_content,
          *splitConfig.system_table == split::SystemTableKind::ICEBERG_ENTRIES,
          splitConfig.system_table_iceberg_partition_specs, splitConfig.system_table_iceberg_metric_fields};
      iceberg_file_reader_ = std::make_unique<IcebergManifestEntryReader>(unit, output_type_, pool_, reads);
    } else if (*splitConfig.system_table == split::SystemTableKind::PAIMON_FILES) {
      if (splitConfig.file_format != split::FileFormatType::METADATA_AVRO) {
        throw std::runtime_error("Paimon files split requires metadata Avro format");
      }
      protocol::v2::PinnedMetadataObject manifest;
      manifest.set_uri(splitConfig.file_path);
      manifest.set_length(splitConfig.length);
      manifest.set_sha256(splitConfig.system_table_object_sha256);
      std::optional<PaimonFilesMetadataReader::Accepted> accepted;
      if (splitConfig.exact_source) {
        const auto& exact = *splitConfig.exact_source;
        auto input = resource::ExactSourceReadFile::openPaimonManifest(
            exact, read_budget_, pool_->shared_from_this(), cancellation_token_);
        accepted.emplace(PaimonFilesMetadataReader::Accepted{
            std::move(input), exact.split.file_detail().system_table().paimon_accepted_snapshot()});
      }
      paimon_files_reader_ = std::make_unique<PaimonFilesMetadataReader>(
          manifest, splitConfig.system_table_snapshot_id, splitConfig.system_table_paimon_files_context,
          output_type_, pool_, reads, std::move(accepted));
    } else if (*splitConfig.system_table == split::SystemTableKind::PAIMON_BRANCHES) {
      if (splitConfig.file_format != split::FileFormatType::METADATA_DIRECTORY) {
        throw std::runtime_error("Paimon branches split requires directory format");
      }
      paimon_branch_reader_ = std::make_unique<PaimonBranchDirectoryReader>(
          splitConfig.file_path, splitConfig.system_table_branch_name,
          splitConfig.system_table_directory_mtime_ms,
          splitConfig.system_table_directory_device,
          splitConfig.system_table_directory_inode,
          splitConfig.system_table_directory_zone_offset_seconds,
          output_type_, pool_);
    } else if (splitConfig.file_format != split::FileFormatType::METADATA_JSON) {
      throw std::runtime_error("System table split requires metadata JSON format");
    } else if (*splitConfig.system_table == split::SystemTableKind::PAIMON_ACCEPTED_SNAPSHOT) {
      PaimonAcceptedSnapshotReadUnit unit{splitConfig.system_table_snapshot_id,
          splitConfig.system_table_schema_id.value(), splitConfig.system_table_paimon_accepted_fingerprint,
          splitConfig.system_table_object_sha256, splitConfig.system_table_paimon_accepted_json};
      paimon_snapshot_reader_ = std::make_unique<PaimonSnapshotJsonReader>(
          std::move(unit), output_type_, pool_, reads);
    } else if (*splitConfig.system_table == split::SystemTableKind::PAIMON_SNAPSHOTS ||
        *splitConfig.system_table == split::SystemTableKind::PAIMON_TAGS ||
        *splitConfig.system_table == split::SystemTableKind::PAIMON_OPTIONS ||
        *splitConfig.system_table == split::SystemTableKind::PAIMON_SCHEMAS) {
      PaimonSnapshotReadUnit unit{
          {splitConfig.file_path, static_cast<uint64_t>(splitConfig.length), splitConfig.system_table_object_sha256},
          splitConfig.system_table_snapshot_id, splitConfig.system_table_tag_name,
          splitConfig.system_table_schema_id,
          *splitConfig.system_table == split::SystemTableKind::PAIMON_SCHEMAS};
      paimon_snapshot_reader_ = std::make_unique<PaimonSnapshotJsonReader>(unit, output_type_, pool_, reads);
    } else if (splitConfig.exact_source) {
      const auto& exact = *splitConfig.exact_source;
      auto file = resource::ExactSourceReadFile::open(exact.split, *exact.storage,
          exact.storage->tenant_id(), exact.deadline_epoch_ms, read_budget_,
          pool_ ? pool_->shared_from_this() : nullptr, cancellation_token_, scoped_source_reader_factory_);
      metadata_reader_ = std::make_unique<IcebergMetadataJsonReader>(
          std::move(file), splitConfig.length, *splitConfig.system_table, output_type_, pool_, reads);
    } else {
      metadata_reader_ = std::make_unique<IcebergMetadataJsonReader>(
          splitConfig.file_path, splitConfig.length, *splitConfig.system_table,
          output_type_, pool_, reads);
    }
    return;
  }

  // Paimon MOR merge: when needs_merge=true, create per-level readers
  // and feed them into a MergeReader. The single Velox reader is
  // not opened — next() pulls from merge_reader_ instead.
  if (splitConfig.paimon.has_value() &&
      splitConfig.paimon->needs_merge) {
    initializeMergeReader(splitConfig);
    return;
  }

  // Lance file format: dispatch to LanceBatchReader instead of Velox DWIO.
  // Supports mixed-format scans where some splits are Parquet/ORC and
  // others are Lance within the same table.
  if (splitConfig.file_format == split::FileFormatType::LANCE) {
    openLanceReader(splitConfig, pangrovaSplit->selectedTask);
    return;
  }

  // COW / read-optimized path: when needs_merge=false the split is
  // fully compacted — read as a plain scan via openVeloxReader().
  openVeloxReader(splitConfig);
}

void PangrovaVeloxDataSource::prepareSplitState(
    const split::SplitConfig& config) {
  checkCancelled();
  file_evolution_output_type_.reset();
  parquet_uuid_read_plan_.reset();
  parquet_requested_reader_type_.reset();
  physical_lance_file_ = config.physical_lance_file;
  current_data_object_id_ = config.data_object_id;
  current_source_id_ = config.table_name;
  current_source_snapshot_ = config.source_snapshot;
  source_object_identity_requested_ = false;
  for (size_t channel = 0; channel < output_type_->size(); ++channel) {
    if (!isSourceIdentityConstant(output_type_->nameOf(channel))) {
      continue;
    }
    if (output_type_->childAt(channel)->kind() !=
            facebook::velox::TypeKind::VARCHAR) {
      throw std::runtime_error(
          "Native source-object identity column must occur once and be VARCHAR");
    }
    source_object_identity_requested_ = true;
  }
  if (source_object_identity_requested_ && current_data_object_id_.empty()) {
    throw std::runtime_error(
        "Native source-object identity column requires split data_object_id");
  }

  // Store partition values for injection in next().
  // For Iceberg: uses SplitConfig.partition_values (identity + hidden
  // transforms pre-evaluated on Java side).
  // For Paimon: uses PaimonConfig.partition_values.
  if (config.paimon.has_value() &&
      !config.paimon->partition_values.empty()) {
    current_partition_values_ = config.paimon->partition_values;
  } else {
    current_partition_values_ = config.partition_values;
  }

  // Store schema evolution config for column mapping and type promotion
  // in next(). Shared by Iceberg and Paimon — both populate
  // SplitConfig.column_mappings and SplitConfig.type_promotions from
  // the SplitInfo proto SchemaEvolution message on the Java side.
  current_column_mappings_ = config.column_mappings;
  current_type_promotions_ = config.type_promotions;
  retrieval_candidates_ = config.retrieval_candidates;

  prepareSplitDeletes(config);
  // Paimon changelog mode: when changelog_mode=true, the split's
  // Parquet file contains a _row_kind column (TINYINT: 0=+I, 1=-U,
  // 2=+U, 3=-D). The Velox reader reads _row_kind as a regular column
  // if the planner includes it in output_type_.
  changelog_mode_ = config.paimon.has_value() &&
                    config.paimon->changelog_mode;

  // Store required subfields for subfield pruning (Task 2.20).
  // When non-empty, createReaderPair() adds only the listed subfields
  // to the ScanSpec for nested columns, reducing I/O for wide structs.
  current_required_subfields_ = config.required_subfields;

  if (changelog_mode_) {
    auto rowKindIdx = output_type_->getChildIdxIfExists("_row_kind");
    if (!rowKindIdx.has_value()) {
      PANGROVA_LOG_WARN << "paimon_changelog_mode=misconfigured"
                      << " file_path=" << current_file_path_
                      << " output_type does not contain _row_kind column"
                      << " changelog semantics will be incorrect";
    } else {
      PANGROVA_LOG_INFO << "paimon_changelog_mode=active"
                      << " file_path=" << current_file_path_
                      << " _row_kind_column_index=" << rowKindIdx.value();
    }
  }

  if (config.deletion_vector && config.paimon && config.paimon->needs_merge) {
    // The top-level reference may repeat the primary member. A group has no
    // global positional domain, so only the matching file may consume it.
    size_t matches = 0;
    for (const auto& level : config.paimon->lsm_levels) {
      for (const auto& file : level.files) {
        if (file.file_path != config.file_path) continue;
        if (!file.deletion_vector ||
            file.deletion_vector->SerializeAsString() != config.deletion_vector->SerializeAsString()) {
          throw std::invalid_argument("Paimon merge primary vector differs from its member");
        }
        ++matches;
      }
    }
    if (matches != 1) throw std::invalid_argument("Paimon merge requires one primary deletion reference");
  } else if (config.deletion_vector) {
    if (config.deletion_vector->has_exact_revision()) {
      if (!config.exact_source) {
        throw std::invalid_argument("Exact Paimon vector requires its original logical task source");
      }
      auto taskPool = pool_ ? pool_->shared_from_this() : nullptr;
      auto vector = resource::ExactSourceReadFile::openPaimonDeletionVector(*config.exact_source, read_budget_,
          taskPool, cancellation_token_);
      delete_filters_.push_back(std::make_unique<delete_filter::PaimonSnapshotDeletionFilter>(
          *config.deletion_vector, [vector, taskPool](uint64_t offset, uint64_t length,
              const delete_filter::PaimonSnapshotDeletionFilter::ConsumeRange& consume) {
            resource::TaskReadBuffer buffer(taskPool, length);
            // Original borrowed read uses bounded provider windows and one
            // total read-meter attempt, while the decoder needs contiguous bytes.
            consume(vector->pread(offset, length, buffer.data()));
          }));
    } else {
      if (config.exact_source || config.exact_paimon_mor) {
        throw std::invalid_argument("Exact Paimon input cannot consume an ordinary deletion vector");
      }
      delete_filters_.push_back(std::make_unique<delete_filter::PaimonSnapshotDeletionFilter>(
          *config.deletion_vector, resource::OrdinaryObjectRangeReader::Task{config.storage_binding,
              config.paimon_vector_deadline_epoch_ms, read_budget_, pool_ ? pool_->shared_from_this() : nullptr,
              cancellation_token_}));
    }
  }
}

void PangrovaVeloxDataSource::prepareSplitDeletes(const split::SplitConfig& config) {
  iceberg_equality_fields_.clear();
  iceberg_equality_visible_type_.reset();
  if (config.exact_iceberg_equality) {
    iceberg_delete_identity_.reset();
    delete_filters_.clear();
#if PANGROVA_HAS_VELOX_DELETE_READER
    if (!config.iceberg || config.iceberg->delete_files.empty() || !read_budget_ || !pool_ ||
        config.exact_source || config.exact_paimon_mor || config.deletion_vector || config.retrieval_candidates ||
        source_object_identity_requested_ || output_type_->containsChild(kPhysicalRowPositionColumnName)) {
      throw std::invalid_argument("Exact Iceberg equality task requires an original unfiltered physical scan");
    }
    const auto& group = *config.exact_iceberg_equality;
    delete_filter::EqualityDeleteKeyBudget bounds(group.maximumDecodedKeys(), group.maximumEncodedKeyBytes());
    auto remainingPositionRows = group.maximumDecodedPositionRows();
    for (size_t ordinal = 0; ordinal < config.iceberg->delete_files.size(); ++ordinal) {
      const auto& deletion = config.iceberg->delete_files[ordinal];
      if (deletion.file_path != group.dependency(ordinal).uri ||
          deletion.retained_equality.has_value() == deletion.retained_position.has_value()) {
        throw std::invalid_argument("Exact Iceberg read has a different delete dependency");
      }
      const auto handle = resource::ExactSourceReadFile::openIcebergEqualityMember(
          group, ordinal, read_budget_, pool_->shared_from_this(), cancellation_token_);
      if (deletion.retained_position) {
        const auto& position = *deletion.retained_position;
        const auto recordCount = static_cast<uint64_t>(deletion.record_count);
        auto positions = delete_filter::DeleteFileReader::readExactPositions(handle, position.content_sha256,
            group.data().uri, recordCount, position.data_record_count, remainingPositionRows);
        remainingPositionRows -= recordCount;
        delete_filters_.push_back(std::make_unique<delete_filter::PositionDeleteFilter>(std::move(positions)));
        continue;
      }
      const auto& evidence = *deletion.retained_equality;
      std::vector<std::string> dataColumns;
      std::vector<std::string> deleteColumns;
      for (const auto& column : evidence.columns) {
        dataColumns.push_back(column.data_column);
        deleteColumns.push_back(column.delete_column);
      }
      std::vector<facebook::velox::TypePtr> types;
      auto keys = delete_filter::DeleteFileReader::readExactEqualityKeys(
          handle, evidence.content_sha256, deleteColumns, bounds, &types);
      if (types.size() != dataColumns.size()) {
        throw std::invalid_argument("Exact Iceberg equality dependency returned a different key arity");
      }
      for (size_t column = 0; column < types.size(); ++column) {
        using facebook::velox::TypeKind;
        const auto kind = types[column]->kind();
        if (kind != TypeKind::INTEGER && kind != TypeKind::BIGINT && kind != TypeKind::BOOLEAN &&
            kind != TypeKind::VARCHAR && kind != TypeKind::VARBINARY) {
          throw std::invalid_argument("Exact Iceberg equality read has an unqualified key type");
        }
        auto [entry, inserted] = iceberg_equality_fields_.try_emplace(dataColumns.at(column), types[column]);
        if (!inserted && !entry->second->equivalent(*types[column])) {
          throw std::invalid_argument("Exact Iceberg equality dependencies disagree on a key type");
        }
      }
      delete_filters_.push_back(std::make_unique<delete_filter::EqualityDeleteFilter>(
          std::move(dataColumns), std::move(keys)));
    }
    return;
#else
    throw std::runtime_error("Exact Iceberg equality reader requires the qualified Native Parquet build");
#endif
  }
  std::optional<IcebergDeleteIdentity> identity;
  if (config.iceberg && !config.iceberg->delete_files.empty() && read_budget_
      && !config.source_snapshot.empty() && !config.data_object_id.empty()
      && !config.deletion_vector && std::ranges::all_of(config.iceberg->delete_files,
          [](const auto& deletion) { return deletion.delete_type == "position"; })) {
    const auto& iceberg = *config.iceberg;
    identity.emplace(IcebergDeleteIdentity{
        config.table_name, config.source_snapshot, config.data_object_id, config.file_path,
        iceberg.snapshot_id, iceberg.data_sequence_number, iceberg.data_file_size_bytes,
        config.file_system_config, iceberg.delete_files});
  }
  if (identity && identity == iceberg_delete_identity_) {
    // Check the same task's read owner even when no backend call is needed.
    const auto admitted = read_budget_->begin(0, resource::TaskObjectReadBudget::Operation::METADATA);
    return;
  }

  iceberg_delete_identity_.reset();
  delete_filters_.clear();
  if (!config.iceberg || config.iceberg->delete_files.empty()) return;
  std::optional<MetadataReadContext> reads;
  if (read_budget_ || config.file_system_config) {
    reads.emplace(read_budget_, cancellation_token_, config.file_system_config,
        pool_ ? pool_->shared_from_this() : nullptr);
  }
  delete_filters_ = delete_filter::RowDeleteFilterFactory::create(
      *config.iceberg, config.file_path, reads ? &*reads : nullptr);
  iceberg_delete_identity_ = std::move(identity);
}

void PangrovaVeloxDataSource::createReaderPair(
    const split::SplitConfig& splitConfig,
    std::unique_ptr<facebook::velox::dwio::common::Reader>& outReader,
    std::unique_ptr<facebook::velox::dwio::common::RowReader>& outRowReader,
    facebook::velox::RowTypePtr requestedType,
    std::unique_ptr<ParquetUuidReadPlan>* uuidReadPlan,
    bool allowPredicatePushdown) {
#if PANGROVA_HAS_VELOX_DWIO
  const auto& target_type = requestedType ? requestedType : output_type_;
  // Exact sources are opened exclusively by the scoped provider SPI. The
  // legacy path converter applies only to the ambient Velox filesystem.
  const bool exactSource =
      splitConfig.exact_source || splitConfig.exact_paimon_mor || splitConfig.exact_iceberg_equality;
  const auto cleanPath = exactSource ? splitConfig.file_path
      : split::normalizeToS3Uri(split::stripFilePrefix(splitConfig.file_path));
  const auto format = resolveFileFormat(splitConfig.file_format);

  std::shared_ptr<facebook::velox::ReadFile> readFile;
  if (splitConfig.exact_paimon_mor) {
    if (!splitConfig.exact_paimon_member || splitConfig.exact_source) {
      throw std::invalid_argument("Exact Paimon MOR requires one original member reader");
    }
    const auto& group = *splitConfig.exact_paimon_mor;
    const auto& member = group.member(*splitConfig.exact_paimon_member);
    if (member.uri != splitConfig.file_path || member.size != static_cast<uint64_t>(splitConfig.length)) {
      throw std::invalid_argument("Paimon merge member differs from its original exact identity");
    }
    readFile = resource::ExactSourceReadFile::openPaimonMorMember(group, *splitConfig.exact_paimon_member,
        read_budget_, pool_ ? pool_->shared_from_this() : nullptr, cancellation_token_);
  } else if (splitConfig.exact_iceberg_equality) {
    const auto& group = *splitConfig.exact_iceberg_equality;
    readFile = resource::ExactSourceReadFile::openIcebergEqualityMember(group, std::nullopt,
        read_budget_, pool_ ? pool_->shared_from_this() : nullptr, cancellation_token_);
  } else if (splitConfig.exact_source) {
    const auto& exact = *splitConfig.exact_source;
    readFile = resource::ExactSourceReadFile::open(exact.split, *exact.storage,
        exact.storage->tenant_id(), exact.deadline_epoch_ms, read_budget_,
        pool_ ? pool_->shared_from_this() : nullptr, cancellation_token_, scoped_source_reader_factory_);
  } else {
    if (cleanPath.starts_with("s3://") && !splitConfig.file_system_config) {
      throw std::runtime_error("Native S3 read requires the exact Worker-local catalog");
    }
    const auto& fileSystemConfig = splitConfig.file_system_config ? splitConfig.file_system_config : file_system_config_;
    auto fileSystem = facebook::velox::filesystems::getFileSystem(cleanPath, fileSystemConfig);
    if (!fileSystem) {
      throw std::runtime_error(
          "No registered Velox filesystem for data object: " + cleanPath);
    }
    std::optional<int64_t> snapshotFileSize;
    if (cleanPath.starts_with("s3://") && splitConfig.expected_file_sha256.empty()
        && splitConfig.iceberg && splitConfig.iceberg->data_file_size_bytes > 0) {
      snapshotFileSize = splitConfig.iceberg->data_file_size_bytes;
    }
    if (read_budget_) {
      auto admitted = resource::TaskBudgetReadFile::open(
          *fileSystem, cleanPath, read_budget_, cancellation_token_, snapshotFileSize,
          pool_ ? pool_->shared_from_this() : nullptr);
      if (!splitConfig.expected_file_sha256.empty()) {
        admitted->verifySha256(splitConfig.expected_file_sha256, splitConfig.length);
      }
      readFile = std::move(admitted);
    } else {
      if (!splitConfig.expected_file_sha256.empty()) {
        throw std::runtime_error("Qualified task input requires its admitted read owner");
      }
      facebook::velox::filesystems::FileOptions options;
      options.fileSize = snapshotFileSize;
      readFile = fileSystem->openFileForRead(cleanPath, options);
    }
  }
  const auto fileSize = readFile->size();
  const auto start = static_cast<uint64_t>(splitConfig.start_offset);
  const auto length = static_cast<uint64_t>(splitConfig.length);
  if (splitConfig.start_offset < 0 || splitConfig.length < 0 ||
      (length == 0 && start != 0) || start > fileSize || length > fileSize - start) {
    throw std::runtime_error("Parquet split byte range exceeds the opened file");
  }
  const bool partialRange = length != 0 && (start != 0 || length != fileSize);

  facebook::velox::dwio::common::ReaderOptions readerOpts(pool_);
  readerOpts.setFileFormat(format);

  // The SDK defaults preload up to 8 MiB during footer lookup. A narrow
  // scan must be able to fetch the footer and selected chunks independently.
  static constexpr uint64_t kProjectedParquetFooterBytes = 64L * 1024;
  const bool sparseParquet = format == facebook::velox::dwio::common::FileFormat::PARQUET
      && target_type->size() <= scan_schema_->size() / 2;
  if (partialRange || exactSource) {
    // Fetch the footer separately for a bounded read or a task-owned version lease.
    readerOpts.setFilePreloadThreshold(0);
    readerOpts.setFooterSpeculativeIoSize(
        std::clamp<uint64_t>(fileSize / 4, 8, kProjectedParquetFooterBytes));
  } else if (sparseParquet) {
    readerOpts.setFilePreloadThreshold(kProjectedParquetFooterBytes);
    readerOpts.setFooterSpeculativeIoSize(kProjectedParquetFooterBytes);
  }

  // IO executor for async prefetch. Velox uses this to overlap IO with
  // computation: while the current batch is being processed, the next row
  // group is prefetched in the background.
  auto ioExecutor =
      pangrova::jni::NativeEngineLifecycle::instance().ioExecutor();
  if (ioExecutor && !exactSource) {
    readerOpts.setIOExecutor(std::move(ioExecutor));
  }

  // Task 2.18 (CoalesceIO): Configure reader-level I/O coalescing for
  // small files. The Velox reader merges adjacent column chunk reads into
  // fewer, larger I/O requests when the gap between them is smaller than
  // maxCoalesceDistance. This reduces I/O round-trips by 50-70% for small
  // Parquet/ORC files with many columns.
  // - maxCoalesceDistance: merge reads separated by up to 512KB of gap
  // - maxCoalesceBytes: single coalesced read up to 8MB
  static constexpr int64_t kMaxCoalesceDistance = 512L * 1024;   // 512KB
  static constexpr int64_t kMaxCoalesceBytes = 8L * 1024 * 1024; // 8MB
  readerOpts.setMaxCoalesceDistance(exactSource ? 0 : kMaxCoalesceDistance);
  readerOpts.setMaxCoalesceBytes(kMaxCoalesceBytes);

  std::unique_ptr<facebook::velox::dwio::common::BufferedInput> input;
#if PANGROVA_HAS_CACHED_BUFFERED_INPUT && PANGROVA_HAS_VELOX_ASYNC_CACHE
  auto* cache = facebook::velox::cache::AsyncDataCache::getInstance();
  // A path or a catalog credential cannot prove immutable contents. Only the task's
  // already verified whole-file COPY input can reuse pages, including after an SSD restart.
  const auto ids = cache && !exactSource && read_budget_ && !splitConfig.expected_file_sha256.empty()
      ? split::copyFileCacheIds(splitConfig, read_budget_->tenantId())
      : std::nullopt;
  if (ids) {
    checkCancelled();
    auto ioStats = std::make_shared<facebook::velox::dwio::common::IoStatistics>();
    input = std::make_unique<facebook::velox::dwio::common::CachedBufferedInput>(
        readFile,
        facebook::velox::dwio::common::MetricsLog::voidLog(),
        facebook::velox::StringIdLease(facebook::velox::fileIds(), ids->file),
        cache,
        std::shared_ptr<facebook::velox::cache::ScanTracker>(),
        facebook::velox::StringIdLease(facebook::velox::fileIds(), ids->group),
        ioStats,
        std::shared_ptr<facebook::velox::IoStats>(),
        nullptr,
        readerOpts);
  }
#endif
  if (!input) {
    input = std::make_unique<facebook::velox::dwio::common::BufferedInput>(
        readFile, *pool_);
  }
  outReader =
      facebook::velox::dwio::common::getReaderFactory(format)
          ->createReader(std::move(input), readerOpts);

  if (source_object_identity_requested_) {
    for (const auto& name : outReader->rowType()->names()) {
      if (isSourceIdentityConstant(name) || name == kPhysicalRowPositionColumnName) {
        throw std::runtime_error("Physical source file shadows a reserved identity column");
      }
    }
  }
  facebook::velox::dwio::common::RowReaderOptions rowOpts;
  if (partialRange) {
    rowOpts.range(start, length);
  }
  // Velox defaults Parquet timestamps to millisecond output precision. Keep
  // the file's microsecond and nanosecond fractions through scans and sorts.
  rowOpts.setTimestampPrecision(
      facebook::velox::TimestampPrecision::kNanoseconds);

  // Schema evolution: when column mappings are present, build a "reader type"
  // that uses source (physical) column names from the file schema. The Parquet
  // reader matches columns by name, so renamed columns would fail without this.
  // Post-processing (applyColumnMapping) renames back to target names.
  std::unordered_map<std::string, size_t> target_to_mapping;
  if (!requestedType) {
    for (size_t i = 0; i < current_column_mappings_.size(); ++i) {
      auto lower_target = current_column_mappings_[i].target_name;
      std::transform(lower_target.begin(), lower_target.end(),
                     lower_target.begin(), ::tolower);
      target_to_mapping[lower_target] = i;
    }
  }
  std::vector<std::string> reader_names;
  std::vector<facebook::velox::TypePtr> reader_types;
  auto evolved_types = target_type->children();
  reader_names.reserve(target_type->size() + 1);
  reader_types.reserve(target_type->size() + 1);
  bool score_column_requested = false;
  for (size_t i = 0; i < target_type->size(); ++i) {
    auto col_name = target_type->nameOf(i);
    if (isSourceIdentityConstant(col_name)) {
      continue;
    }
    if (col_name == kMaterializedRetrievalScoreColumnName) {
      if (score_column_requested || target_type->childAt(i)->kind() !=
              facebook::velox::TypeKind::DOUBLE) {
        throw std::runtime_error(
            "Materialized retrieval score column is duplicated or not DOUBLE");
      }
      score_column_requested = true;
      continue;
    }
    auto lower_col = col_name;
    std::transform(lower_col.begin(), lower_col.end(),
                   lower_col.begin(), ::tolower);
    auto it = target_to_mapping.find(lower_col);
    auto physical_type = target_type->childAt(i);
    if (!requestedType) {
      for (const auto& mapping : current_column_mappings_) {
        if (mapping.target_name == col_name && mapping.source_id < 0) {
          col_name.clear();
          break;
        }
      }
      for (const auto& promotion : current_type_promotions_) {
        if (promotion.column_name == target_type->nameOf(i)) {
          physical_type = resolveSchemaEvolutionType(promotion.source_type);
          evolved_types[i] = physical_type;
          break;
        }
      }
    }
    if (col_name.empty()) continue;
    bool mapped = it != target_to_mapping.end();
    auto physical_name = mapped ? current_column_mappings_[it->second].source_name : col_name;
    if (!requestedType && splitConfig.iceberg && col_name != kPhysicalRowPositionColumnName &&
        !outReader->rowType()->containsChild(physical_name)) {
      if (current_partition_values_.contains(col_name)) continue;
      // Keep the missing column out of DWIO's projection. Preserve an explicit
      // mapping's identity even when the logical name belongs to another field.
      if (mapped) {
        current_column_mappings_[it->second].source_id = -1;
      } else {
        current_column_mappings_.push_back({.source_id = -1, .source_name = col_name,
            .target_name = col_name, .default_value = {}});
      }
      continue;
    }
    reader_names.push_back(std::move(physical_name));
    reader_types.push_back(physical_type);
  }
  if (!requestedType) {
    file_evolution_output_type_ = facebook::velox::ROW(target_type->names(), std::move(evolved_types));
  }
  if (score_column_requested != (retrieval_candidates_ && retrieval_candidates_->scores)) {
    throw std::runtime_error(
        "Query plan and split disagree on materialized retrieval scoring");
  }
  if (splitConfig.exact_iceberg_equality) {
    iceberg_equality_visible_type_ = facebook::velox::ROW(reader_names, reader_types);
    std::vector<std::string> keys;
    keys.reserve(iceberg_equality_fields_.size());
    for (const auto& field : iceberg_equality_fields_) keys.push_back(field.first);
    std::sort(keys.begin(), keys.end());
    for (const auto& name : keys) {
      const auto& expected = iceberg_equality_fields_.at(name);
      const auto channel = outReader->rowType()->getChildIdxIfExists(name);
      if (!channel || !outReader->rowType()->childAt(*channel)->equivalent(*expected)) {
        throw std::invalid_argument("Exact Iceberg data file lacks its physical equality key type");
      }
      const auto projected = std::find(reader_names.begin(), reader_names.end(), name);
      if (projected == reader_names.end()) {
        reader_names.push_back(name);
        reader_types.push_back(expected);
      } else if (!reader_types.at(projected - reader_names.begin())->equivalent(*expected)) {
        throw std::invalid_argument("Exact Iceberg projection changes an equality key's physical type");
      }
    }
  }
  auto readerType = facebook::velox::ROW(
      std::move(reader_names), std::move(reader_types));

  if (retrieval_candidates_ &&
      !readerType->containsChild(kPhysicalRowPositionColumnName)) {
    auto reader_names = readerType->names();
    auto reader_types = readerType->children();
    reader_names.emplace_back(kPhysicalRowPositionColumnName);
    reader_types.push_back(facebook::velox::BIGINT());
    readerType = facebook::velox::ROW(
        std::move(reader_names), std::move(reader_types));
  }
  if (format == facebook::velox::dwio::common::FileFormat::PARQUET &&
      readerType->containsChild(kPhysicalRowPositionColumnName)) {
    const auto& names = readerType->names();
    if (std::count(names.begin(), names.end(), kPhysicalRowPositionColumnName) != 1) {
      throw std::invalid_argument("Parquet physical row-position projection must be unique");
    }
    const auto channel = readerType->getChildIdx(kPhysicalRowPositionColumnName);
    if (channel + 1 < readerType->size()) {
      if (requestedType) {
        throw std::invalid_argument("Nested merge readers cannot reorder physical row positions");
      }
      // Pinned Velox Parquet checks regular output channels against the
      // physical file width while constructing child readers. A synthetic row
      // index before a real field can incorrectly mark that field missing.
      // Keep file fields contiguous and put the generated index last; restore
      // the requested field order before any downstream filtering or mapping.
      parquet_requested_reader_type_ = readerType;
      auto readerNames = names;
      auto readerTypes = readerType->children();
      movePhysicalRowIndexToEnd(readerNames, channel);
      movePhysicalRowIndexToEnd(readerTypes, channel);
      readerType = facebook::velox::ROW(std::move(readerNames), std::move(readerTypes));
    }
  }
  current_reader_output_type_ = readerType;

  auto uuidPlan = format == facebook::velox::dwio::common::FileFormat::PARQUET
      ? ParquetUuidReadPlan::create(readerType, *outReader->typeWithId(), expression_evaluator_)
      : nullptr;
  if (uuidPlan && !uuidReadPlan) {
    throw std::logic_error("Parquet UUID reader must retain its logical conversion plan");
  }
  rowOpts.select(
      std::make_shared<facebook::velox::dwio::common::ColumnSelector>(
          uuidPlan ? uuidPlan->physicalType() : readerType));
  if (uuidReadPlan) *uuidReadPlan = std::move(uuidPlan);

  // Task 2.22 (Eager First Stripe): For small files, eagerly load the first
  // stripe/row-group metadata to avoid a second I/O round-trip. Large files
  // keep lazy loading to avoid blocking on metadata of stripes that may be
  // pruned by predicate pushdown.
  // L2-6: Threshold is now configurable (was hardcoded 1MB).
  const bool isSmallFile =
      fileSize > 0 && eager_first_stripe_threshold_bytes_ > 0 &&
      fileSize < static_cast<uint64_t>(eager_first_stripe_threshold_bytes_);
  rowOpts.setEagerFirstStripeLoad(!partialRange && isSmallFile
      && (!sparseParquet || fileSize <= kProjectedParquetFooterBytes));

  // Task 2.16 (Parquet Page Index): Enable column index filtering for
  // page-level data skipping. When SubfieldFilters are present on the
  // ScanSpec, the Velox Parquet reader uses ColumnIndex (page-level
  // min/max statistics) to skip non-matching pages (8KB-1MB granularity),
  // which is 100-1000x finer than row-group level (128MB). This flag
  // ensures the reader loads and evaluates page index metadata.
  // L3-1: Guarded by PANGROVA_VELOX_HAS_PAGE_INDEX. Enable via cmake:
  //   -DPANGROVA_VELOX_HAS_PAGE_INDEX=ON (when Velox version exposes API).
#ifdef PANGROVA_VELOX_HAS_PAGE_INDEX
  rowOpts.setColumnReaderStatisticsBasedFiltering(true);
#endif

  // Task 2.17 (ORC Bloom Filter): For ORC/DWRF format, enable bloom
  // filter reading so equality predicates can skip non-matching stripes.
  // ORC bloom filters provide 50-80% I/O reduction for point lookups.
  // L3-2: Guarded by PANGROVA_VELOX_HAS_BLOOM_FILTER. Enable via cmake:
  //   -DPANGROVA_VELOX_HAS_BLOOM_FILTER=ON (when Velox version exposes API).
#ifdef PANGROVA_VELOX_HAS_BLOOM_FILTER
  rowOpts.setUseBloomFilter(true);
#endif

  auto scanSpec =
      std::make_shared<facebook::velox::common::ScanSpec>("root");
  // Task 2.20 (Subfield Pruning): When required_subfields is populated,
  // only add the specified subfields for nested columns (STRUCT/MAP/ARRAY).
  // This avoids reading unnecessary subfields from wide nested types,
  // reducing I/O proportionally to the pruned subfield ratio.
  // When required_subfields is empty, add all fields recursively (default).
  for (facebook::velox::column_index_t i = 0; i < readerType->size(); ++i) {
    const auto& colName = readerType->nameOf(i);
    if (colName == kPhysicalRowPositionColumnName) {
      VELOX_USER_CHECK(
          readerType->childAt(i)->kind() ==
              facebook::velox::TypeKind::BIGINT,
          "Native physical row-position column must be BIGINT");
      auto* row_position = scanSpec->addField(colName, i);
      row_position->setColumnType(
          facebook::velox::common::ScanSpec::ColumnType::kRowIndex);
      continue;
    }
    auto it = current_required_subfields_.find(colName);
    if (it != current_required_subfields_.end() && !it->second.empty()) {
      // Pruned path: add only the top-level field without recursing into
      // all children. Velox ScanSpec with a non-recursive field entry
      // causes the reader to load only the column's metadata, and the
      // listed subfields are added individually below.
      auto* fieldSpec = scanSpec->addField(colName, i);
      for (const auto& subfield : it->second) {
        fieldSpec->addField(subfield, 0);
      }
    } else {
      // Full path: add all subfields recursively (no pruning).
      // For ARRAY/MAP types, we cannot call addFieldRecursively on the
      // root scanSpec with the ARRAY/MAP type directly — that crashes
      // with SIGSEGV in ListColumnReader::ListColumnReader. Instead, we
      // add the top-level field via addField, then use Velox's dedicated
      // addArrayElementFieldRecursively / addMapKey/ValueFieldRecursively
      // APIs on the child spec. These set isArrayElementOrMapEntry_ and
      // use kNoChannel, which is what the ListColumnReader expects.
      auto childType = readerType->childAt(i);
      if (childType->isArray()) {
        auto* arraySpec = scanSpec->addField(colName, i);
        arraySpec->addArrayElementFieldRecursively(*childType->childAt(0));
      } else if (childType->isMap()) {
        auto* mapSpec = scanSpec->addField(colName, i);
        mapSpec->addMapKeyFieldRecursively(*childType->childAt(0));
        mapSpec->addMapValueFieldRecursively(*childType->childAt(1));
      } else {
        scanSpec->addFieldRecursively(colName, *childType, i);
      }
    }
  }
  // Predicate pushdown to DWIO reader level.
  // Decompose simple comparison predicates from the remaining filter into
  // per-column SubfieldFilters on the ScanSpec. This enables the Parquet/DWRF
  // reader to skip entire row groups whose column statistics prove no
  // matching rows. Unsupported predicates are left to the FilterNode above.
  if (allowPredicatePushdown && remaining_filter_ && scanSpec) {
    int pushedFilters = decomposeFilterToScanSpec(
        remaining_filter_, scanSpec, readerType, uuidReadPlan && *uuidReadPlan);
    PANGROVA_LOG_INFO << "predicate_pushdown=active"
                    << " file_path=" << splitConfig.file_path
                    << " filter_type=" << remaining_filter_->type()->toString()
                    << " pushed_subfield_filters=" << pushedFilters
                    << " filter_node=active";
  }


  // The first qualified cohort uses ordinary Parquet and exact integer
  // fields. Never change the physical row stream for deletes, retrieval,
  // identity, schema evolution, partitions or merge semantics.
  if (allowPredicatePushdown &&
      format == facebook::velox::dwio::common::FileFormat::PARQUET &&
      !(uuidReadPlan && *uuidReadPlan)) {
    beginReaderDynamicFilters(scanSpec, readerType, outReader->rowType());
  }
  rowOpts.setScanSpec(scanSpec);

  checkCancelled();
  outRowReader = outReader->createRowReader(rowOpts);
  checkCancelled();
#else
  throw std::runtime_error(
      "Velox DWIO readers not available. Cannot open: " + splitConfig.file_path);
#endif
}

void PangrovaVeloxDataSource::openVeloxReader(
    const split::SplitConfig& split) {
#if PANGROVA_HAS_VELOX_DWIO
  reader_exhausted_ = false;
  velox_reader_.reset();
  velox_row_reader_.reset();

  const auto filePath = (split.exact_source || split.exact_iceberg_equality) ? split.file_path
      : split::normalizeToS3Uri(split::stripFilePrefix(split.file_path));

  try {
    // Positional deletes use the original file row numbers. The outer
    // FilterNode still evaluates the predicate after the delete filter.
    createReaderPair(split, velox_reader_, velox_row_reader_, nullptr,
                     &parquet_uuid_read_plan_, delete_filters_.empty());
  } catch (const std::exception& e) {
    // Preserve the admission or integrity exception for the task owner.
    PANGROVA_LOG_ERROR << "velox_reader_open_failed"
                     << " file_path=" << filePath
                     << " file_format=" << split::fileFormatName(split.file_format)
                     << " error_detail=" << e.what();
    throw;
  }

#else
  reader_exhausted_ = true;
  throw std::runtime_error(
      "Velox DWIO readers not available. Cannot read file: path=" +
      split.file_path + ", format=" +
      split::fileFormatName(split.file_format));
#endif
}

void PangrovaVeloxDataSource::openLanceReader(
    const split::SplitConfig& split,
    const std::shared_ptr<const lance::SelectedLanceTaskFactory>& selectedTask) {
  reader_exhausted_ = false;
#if PANGROVA_HAS_VELOX_DWIO
  velox_reader_.reset();
  velox_row_reader_.reset();
#endif
  lance_reader_.reset();

  const auto& filePath = split.file_path;
  uint64_t version = 0;
  const auto& snapshot = split.source_snapshot;
  const auto [end, error] = std::from_chars(
      snapshot.data(), snapshot.data() + snapshot.size(), version);
  if (error != std::errc{} || end != snapshot.data() + snapshot.size() ||
      version == 0) {
    throw std::invalid_argument(
        "Lance split requires a non-zero decimal source_snapshot version");
  }

  std::unordered_map<std::string, const split::ColumnMappingConfig*>
      mappingsByTarget;
  for (const auto& mapping : current_column_mappings_) {
    auto target = mapping.target_name;
    std::transform(target.begin(), target.end(), target.begin(), ::tolower);
    mappingsByTarget[target] = &mapping;
  }
  std::unordered_map<std::string, const split::TypePromotionConfig*>
      promotionsByColumn;
  for (const auto& promotion : current_type_promotions_) {
    auto column = promotion.column_name;
    std::transform(column.begin(), column.end(), column.begin(), ::tolower);
    promotionsByColumn[column] = &promotion;
  }

  std::vector<std::string> physicalNames;
  std::vector<facebook::velox::TypePtr> physicalTypes;
  std::vector<std::string> dataNames;
  std::vector<facebook::velox::TypePtr> dataTypes;
  for (uint32_t index = 0; index < output_type_->size(); ++index) {
    const auto& targetName = output_type_->nameOf(index);
    if (targetName == kPhysicalRowPositionColumnName || isSourceIdentityConstant(targetName)) {
      continue;
    }
    if (current_partition_values_.contains(targetName)) {
      continue;
    }

    auto normalizedTarget = targetName;
    std::transform(
        normalizedTarget.begin(), normalizedTarget.end(),
        normalizedTarget.begin(), ::tolower);
    auto sourceName = targetName;
    bool present = true;
    if (auto mapping = mappingsByTarget.find(normalizedTarget);
        mapping != mappingsByTarget.end()) {
      sourceName = mapping->second->source_name;
      present = mapping->second->source_id >= 0;
    }

    auto sourceType = output_type_->childAt(index);
    if (auto promotion = promotionsByColumn.find(normalizedTarget);
        promotion != promotionsByColumn.end()) {
      sourceType = resolveSchemaEvolutionType(promotion->second->source_type);
    }
    dataNames.push_back(targetName);
    dataTypes.push_back(sourceType);
    if (!present) continue;
    if (std::find(physicalNames.begin(), physicalNames.end(), sourceName) !=
        physicalNames.end()) {
      throw std::runtime_error(
          "Lance physical projection contains duplicate column '" +
          sourceName + "'");
    }
    physicalNames.push_back(sourceName);
    physicalTypes.push_back(sourceType);
  }
  const bool indexedSelection = selectedTask && split.selected_lance && split.selected_lance->isIndexedRead();
  const bool retainedHistory = selectedTask && split.selected_lance &&
      split.selected_lance->isRetainedHistory();
  if ((indexedSelection || retainedHistory) && (physicalNames.empty() || retrieval_candidates_ ||
      output_type_->containsChild(kPhysicalRowPositionColumnName))) {
    throw std::invalid_argument("Original selected index or event history cannot synthesize a physical-position projection");
  }
  if (!split.physical_lance_file &&
      (output_type_->containsChild(kPhysicalRowPositionColumnName) || retrieval_candidates_ ||
          (selectedTask && physicalNames.empty()))) {
    physicalNames.emplace_back(kPhysicalRowPositionColumnName);
    physicalTypes.push_back(facebook::velox::BIGINT());
  }
  auto physicalType = facebook::velox::ROW(physicalNames, physicalTypes);
  lance_data_output_type_ =
      facebook::velox::ROW(std::move(dataNames), std::move(dataTypes));

  try {
    if (selectedTask) {
      // Consume only the original process-local occurrence and exact frozen
      // projection. Never delegate it to the ordinary file/path reader.
      const auto& unit = *split.selected_lance;
      const auto& accepted = unit.accepted();
      protocol::v2::FileSplitDetail original;
      if (!unit.storage || split.start_offset != 0 || split.length != 0 || split.table_name.empty() ||
          accepted.dataset_uri() != filePath || accepted.version() != version ||
          split.data_object_id != unit.dataObjectId() ||
          unit.storage->SerializeAsString() != split.storage_binding ||
          !original.ParseFromString(split.lance_read_unit) || !unit.matches(original)) {
        throw std::invalid_argument("Selected Lance read differs from the original frozen scan occurrence");
      }
      lance_reader_ = std::make_unique<pangrova::lance::LanceBatchReader>(
          pool_, physicalType, selectedTask->open(unit, read_budget_), scan_schema_);
    } else {
      lance_reader_ = std::make_unique<pangrova::lance::LanceBatchReader>(
          pool_, physicalType, filePath, version, physicalNames,
          split.storage_binding, split.lance_read_unit, split.physical_lance_file ? split.length : 0);
    }
    current_reader_output_type_ = lance_reader_->outputType();
  } catch (const std::exception& e) {
    PANGROVA_LOG_ERROR << "lance_reader_open_failed"
                     << " file_path=" << filePath
                     << " error_detail=" << e.what();
    throw;
  }

  // remaining_filter_ is intentionally not serialized to Lance SQL. Velox
  // expression toString() has no syntax contract with Lance/DataFusion. The
  // canonical relational FilterNode remains responsible for exact filtering.
}

void PangrovaVeloxDataSource::initializeMergeReader(
    const split::SplitConfig& split) {
#if PANGROVA_HAS_VELOX_DWIO
  const auto& paimon = split.paimon.value();
  auto merge_config = paimon;
  merge_reader_output_type_ = output_type_;
  {
    auto names = output_type_->names();
    auto types = output_type_->children();
    for (const auto& key : paimon.primary_keys) {
      if (output_type_->containsChild(key)) continue;
      if (!scan_schema_->containsChild(key)) throw std::invalid_argument("Paimon primary key absent from canonical base schema");
      names.push_back(key);
      types.push_back(scan_schema_->childAt(scan_schema_->getChildIdx(key)));
    }
    for (auto iterator = merge_config.aggregation_specs.begin(); iterator != merge_config.aggregation_specs.end();) {
      if (!scan_schema_->containsChild(iterator->first)) throw std::invalid_argument("Paimon aggregation field absent from canonical base schema");
      if (!output_type_->containsChild(iterator->first)) iterator = merge_config.aggregation_specs.erase(iterator);
      else ++iterator;
    }
    names.emplace_back("_SEQUENCE_NUMBER");
    types.push_back(facebook::velox::BIGINT());
    names.emplace_back("_VALUE_KIND");
    types.push_back(facebook::velox::TINYINT());
    merge_reader_output_type_ = facebook::velox::ROW(std::move(names), std::move(types));
    merge_config.sequence_column = "_SEQUENCE_NUMBER";
  }

  // Create the merge reader from factory (resolves engine type).
  try {
    merge_reader_ =
        merge::MergeReaderFactory::create(merge_config, merge_reader_output_type_);
  } catch (const pangrova::executor::NativeUnsupportedFeatureException&) {
    // Re-throw NativeUnsupportedFeatureException as-is for fallback reporting.
    throw;
  } catch (const std::exception& e) {
    PANGROVA_LOG_ERROR << "merge_reader_init_failed"
                     << " file_path=" << current_file_path_
                     << " merge_engine=" << paimon.merge_engine
                     << " error_detail=" << e.what();
    throw std::runtime_error(
        "Failed to create merge reader: engine=" + paimon.merge_engine +
        ", error=" + e.what());
  }

  if (!merge_reader_) {
    throw std::logic_error("Paimon MOR admission must produce exactly one merge reader");
  }

  // Create one RowReaderWrapper per LSM level file.
  // Evaluate value predicates after primary-key merge so filtering a newer
  // value cannot resurrect an older version from another level.
  std::vector<std::unique_ptr<merge::RowReaderWrapper>> readers;
  size_t ordinal = 0;
  for (const auto& level : paimon.lsm_levels) {
    for (const auto& file : level.files) {
      const auto member = ordinal++;
      const auto& path = file.file_path;
      if (split.exact_paimon_mor && file.file_format != split::FileFormatType::PARQUET) {
        throw std::invalid_argument("Exact Paimon MOR group requires original Parquet members");
      }
      try {
        PhysicalFileSchema schema(merge_reader_output_type_, file.column_mappings, file.type_promotions);
        const auto& physical_type = schema.physicalType();
        std::unique_ptr<delete_filter::RowDeleteFilter> deletion;
        if (split.exact_paimon_mor && split.exact_paimon_mor->vectorFor(member, file.deletion_vector.get())) {
          auto taskPool = pool_ ? pool_->shared_from_this() : nullptr;
          auto vector = resource::ExactSourceReadFile::openPaimonMorVector(*split.exact_paimon_mor, member,
              *file.deletion_vector, read_budget_, taskPool, cancellation_token_);
          deletion = std::make_unique<delete_filter::PaimonSnapshotDeletionFilter>(
              *file.deletion_vector, [vector, taskPool](uint64_t offset, uint64_t length,
                  const delete_filter::PaimonSnapshotDeletionFilter::ConsumeRange& consume) {
                resource::TaskReadBuffer buffer(taskPool, length);
                consume(vector->pread(offset, length, buffer.data()));
              });
        } else if (file.deletion_vector) {
          if (split.exact_source || split.exact_paimon_mor) {
            throw std::invalid_argument("Exact Paimon merge cannot consume an ordinary deletion vector");
          }
          deletion = std::make_unique<delete_filter::PaimonSnapshotDeletionFilter>(
              *file.deletion_vector, resource::OrdinaryObjectRangeReader::Task{split.storage_binding,
                  split.paimon_vector_deadline_epoch_ms, read_budget_, pool_ ? pool_->shared_from_this() : nullptr,
                  cancellation_token_});
        }
        if (file.file_format == split::FileFormatType::LANCE) {
          readers.push_back(std::make_unique<EvolvedMergeBatchReader>(
              std::make_unique<LanceMergeBatchReader>(
                  std::make_unique<pangrova::lance::LanceBatchReader>(pool_, physical_type, path,
                      paimon.snapshot_id, physical_type->names(), split.storage_binding,
                      file.lance_read_unit, file.file_size), std::move(deletion),
                  [this] { checkCancelled(); }), std::move(schema)));
          continue;
        }
        std::unique_ptr<facebook::velox::dwio::common::Reader> reader;
        std::unique_ptr<facebook::velox::dwio::common::RowReader> rowReader;
        std::unique_ptr<ParquetUuidReadPlan> uuidPlan;
        split::SplitConfig fileConfig;
        fileConfig.file_path = path;
        fileConfig.file_format = file.file_format;
        fileConfig.file_system_config = split.file_system_config;
        if (split.exact_paimon_mor) {
          fileConfig.exact_paimon_mor = split.exact_paimon_mor;
          fileConfig.exact_paimon_member = member;
          fileConfig.length = static_cast<int64_t>(file.file_size);
        }
        createReaderPair(fileConfig, reader, rowReader, physical_type, &uuidPlan, false);
        if (deletion && (file.file_format != split::FileFormatType::PARQUET ||
            reader->numberOfRows() != file.deletion_vector->physical_rows())) {
          throw std::invalid_argument("Paimon merge vector differs from the Parquet footer row count");
        }
        // Filtering an update before primary-key merge can resurrect older rows.
        // Keep non-key predicates in the relational FilterNode after the merge.
        readers.push_back(std::make_unique<EvolvedMergeBatchReader>(
            std::make_unique<VeloxBatchReader>(std::move(reader), std::move(rowReader),
                physical_type, std::move(uuidPlan), std::move(deletion), [this] { checkCancelled(); }),
            std::move(schema)));
      } catch (const resource::ObjectReadRejected&) {
        throw;
      } catch (const std::exception& e) {
        PANGROVA_LOG_ERROR << "merge_level_file_open_failed"
                         << " file_path=" << path
                         << " merge_engine=" << paimon.merge_engine
                         << " error_detail=" << e.what();
        throw;
      }
    }
  }

  if (split.exact_paimon_mor && ordinal != split.exact_paimon_mor->size()) {
    throw std::invalid_argument("Paimon merge readers differ from their complete original group");
  }
  if (readers.empty()) {
    merge_reader_.reset();
    reader_exhausted_ = true;
    return;
  }

  merge_reader_->initialize(std::move(readers));
#else
  throw std::runtime_error(
      "Velox DWIO readers not available for Paimon MOR merge.");
#endif
}

std::optional<facebook::velox::RowVectorPtr>
PangrovaVeloxDataSource::nextFromMergeReader(uint64_t batchSize) {
  if (!merge_reader_ || !merge_reader_->hasNext()) {
    merge_reader_.reset();
    // Return nullptr (not nullopt!) to signal split completion.
    // Velox DataSource protocol: nullopt = blocked waiting for connector,
    // nullptr (optional with null value) = split finished / EOF.
    return facebook::velox::RowVectorPtr(nullptr);
  }

  auto rowVector = merge_reader_->next(batchSize, pool_, [this] { checkCancelled(); });
  if (!rowVector || rowVector->size() == 0) {
    merge_reader_.reset();
    return facebook::velox::RowVectorPtr(nullptr);
  }

  completed_rows_ += rowVector->size();
  completed_bytes_ += rowVector->estimateFlatSize();
  if (rowVector->childrenSize() > output_type_->size()) {
    auto children = rowVector->children();
    children.resize(output_type_->size());
    rowVector = std::make_shared<facebook::velox::RowVector>(pool_, output_type_, nullptr,
        rowVector->size(), std::move(children));
  }
  return rowVector;
}

std::optional<facebook::velox::RowVectorPtr> PangrovaVeloxDataSource::next(
    uint64_t size,
    facebook::velox::ContinueFuture& future) {
  checkCancelled();
#if PANGROVA_HAS_VELOX_DWIO
  receivePendingDynamicFilters();
  // Use adaptive batch size, respecting Velox's requested upper bound.
  auto effectiveSize =
      static_cast<uint64_t>(batch_sizer_.getCurrentBatchSize());
  auto batchSize = std::min(size, effectiveSize);

  if (metadata_reader_) {
    auto rowVector = metadata_reader_->next(batchSize);
    checkCancelled();
    if (!rowVector) {
      metadata_reader_.reset();
      return facebook::velox::RowVectorPtr(nullptr);
    }
    completed_rows_ += rowVector->size();
    completed_bytes_ += rowVector->estimateFlatSize();
    return rowVector;
  }
  if (iceberg_manifest_reader_) {
    auto rowVector = iceberg_manifest_reader_->next(batchSize);
    checkCancelled();
    if (!rowVector) {
      iceberg_manifest_reader_.reset();
      return facebook::velox::RowVectorPtr(nullptr);
    }
    completed_rows_ += rowVector->size();
    completed_bytes_ += rowVector->estimateFlatSize();
    return rowVector;
  }
  if (iceberg_file_reader_) {
    auto rowVector = iceberg_file_reader_->next(batchSize);
    checkCancelled();
    if (!rowVector) {
      iceberg_file_reader_.reset();
      return facebook::velox::RowVectorPtr(nullptr);
    }
    completed_rows_ += rowVector->size();
    completed_bytes_ += rowVector->estimateFlatSize();
    return rowVector;
  }
  if (paimon_files_reader_) {
    auto rowVector = paimon_files_reader_->next(batchSize);
    checkCancelled();
    if (!rowVector) {
      paimon_files_reader_.reset();
      return facebook::velox::RowVectorPtr(nullptr);
    }
    completed_rows_ += rowVector->size();
    completed_bytes_ += rowVector->estimateFlatSize();
    return rowVector;
  }
  if (paimon_snapshot_reader_) {
    auto rowVector = paimon_snapshot_reader_->next(batchSize);
    checkCancelled();
    if (!rowVector) {
      paimon_snapshot_reader_.reset();
      return facebook::velox::RowVectorPtr(nullptr);
    }
    completed_rows_ += rowVector->size();
    completed_bytes_ += rowVector->estimateFlatSize();
    return rowVector;
  }
  if (paimon_branch_reader_) {
    auto rowVector = paimon_branch_reader_->next(batchSize);
    checkCancelled();
    if (!rowVector) {
      paimon_branch_reader_.reset();
      return facebook::velox::RowVectorPtr(nullptr);
    }
    completed_rows_ += rowVector->size();
    completed_bytes_ += rowVector->estimateFlatSize();
    return rowVector;
  }

  // Paimon MOR merge path: pull from merge reader when present.
  // Each immutable file was evolved before primary-key merge. Reapplying one
  // primary file's mapping here could misbind a newly-added reused column name.
  if (merge_reader_) {
    auto merged = nextFromMergeReader(batchSize);
    checkCancelled();
    if (!merged.value()) {
      // Merge reader exhausted — propagate split completion signal (nullptr).
      return merged;
    }
    auto rowVector = merged.value();
    return applyDynamicFilters(
        injectPartitionColumns(rowVector, current_partition_values_, output_type_, pool_));
  }

  // Lance file format path: pull from Lance reader when present.
  // After read, apply partition injection and schema evolution (same as
  // Parquet/ORC path). This enables mixed-format scans where some splits
  // are Parquet and others are Lance within the same table.
  if (lance_reader_) {
    if (!lance_reader_->hasNext()) {
      lance_reader_.reset();
      return facebook::velox::RowVectorPtr(nullptr);
    }
    auto rowVector = lance_reader_->next(batchSize);
    checkCancelled();
    if (!rowVector || rowVector->size() == 0) {
      lance_reader_.reset();
      return facebook::velox::RowVectorPtr(nullptr);
    }
    completed_rows_ += rowVector->size();
    const auto flatSize = rowVector->estimateFlatSize();
    completed_bytes_ += flatSize;
    batch_sizer_.calibrate(static_cast<int64_t>(flatSize), static_cast<int64_t>(rowVector->size()));
    auto* parent = pool_->parent();
    if (parent && parent->capacity() > 0) {
      batch_sizer_.adjustForMemoryPressure(
          static_cast<double>(parent->reservedBytes()) / static_cast<double>(parent->capacity()));
    }
    facebook::velox::VectorPtr datasetPositions;
    if (!physical_lance_file_) {
      auto channel = rowVector->type()->asRow().getChildIdxIfExists(kPhysicalRowPositionColumnName);
      if (channel) datasetPositions = rowVector->childAt(*channel);
    }
    rowVector = applyLancePostProcessing(std::move(rowVector));
    rowVector = applyLanceIdentity(std::move(rowVector), std::move(datasetPositions));
    // A successful physical read may have no visible rows after ordinary
    // snapshot deletes or candidate selection. As for the DWIO path, only
    // the actual source EOF may finish the split.
    if (!rowVector || rowVector->size() == 0) {
      return std::static_pointer_cast<facebook::velox::RowVector>(
          facebook::velox::BaseVector::create(output_type_, 0, pool_));
    }
    return applyDynamicFilters(std::move(rowVector));
  }

  if (reader_exhausted_ || !velox_row_reader_) {
    // Reader already exhausted or not initialized — signal split completion.
    // Velox DataSource protocol: nullptr (optional with null value) = split
    // finished / EOF; nullopt (empty optional) = blocked waiting for connector.
    return facebook::velox::RowVectorPtr(nullptr);
  }

  // Late publications take effect only at the next owning-driver read
  // boundary. Velox's already-enumerated Parquet row groups are not rebuilt.
  refreshReaderDynamicFilters(true);

  // Read directly from Velox native reader — produces RowVector with
  // zero Arrow conversion overhead.
  // L2-7: Measure IO latency to feed AdaptiveBatchSizer.
  auto io_start = std::chrono::steady_clock::now();
  auto result = facebook::velox::BaseVector::create(
      parquet_uuid_read_plan_ ? parquet_uuid_read_plan_->physicalType() :
          current_reader_output_type_ ? current_reader_output_type_ : output_type_,
      0,
      pool_);
  // Positional deletes use the file-global row where this unfiltered batch begins.
  const bool applyDeletes = !delete_filters_.empty() && !retrieval_candidates_;
  const auto firstPhysicalRow = applyDeletes ? velox_row_reader_->nextRowNumber() : 0;
  uint64_t rowsRead = velox_row_reader_->next(batchSize, result);
  checkCancelled();
  auto io_elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - io_start).count();

  if (rowsRead == 0) {
    velox_row_reader_->updateRuntimeStats(dwio_runtime_stats_);
    reader_exhausted_ = true;
    active_reader_scan_spec_.reset();
    // Reader produced zero rows — split is done. Signal split completion.
    // Velox DataSource protocol: nullptr (optional with null value) = split
    // finished / EOF; nullopt (empty optional) = blocked waiting for connector.
    return facebook::velox::RowVectorPtr(nullptr);
  }

  auto rowVector =
      std::dynamic_pointer_cast<facebook::velox::RowVector>(result);
  if (!rowVector) {
    throw std::runtime_error("Native source reader returned a non-row vector");
  }
  // RowReader::next reports the number of input rows scanned, including
  // rows rejected by physical predicates. An empty output is not EOF.
  VELOX_CHECK_LE(static_cast<uint64_t>(rowVector->size()), rowsRead);
  if (applyDeletes &&
      (firstPhysicalRow < 0 || rowsRead != static_cast<uint64_t>(rowVector->size()))) {
    throw std::runtime_error("Delete filtering requires an unfiltered physical row batch");
  }
  completed_rows_ += rowsRead;
  reader_has_scanned_rows_ = true;
  dwio_reader_filtered_rows_ += rowsRead - static_cast<uint64_t>(rowVector->size());
  if (rowVector->size() == 0) {
    return std::static_pointer_cast<facebook::velox::RowVector>(
        facebook::velox::BaseVector::create(output_type_, 0, pool_));
  }
  if (iceberg_equality_visible_type_) {
    rowVector = applyDeleteFilter(std::move(rowVector), firstPhysicalRow);
    if (!rowVector || rowVector->size() == 0) {
      return std::static_pointer_cast<facebook::velox::RowVector>(
          facebook::velox::BaseVector::create(output_type_, 0, pool_));
    }
  }
  if (parquet_uuid_read_plan_) rowVector = parquet_uuid_read_plan_->convert(rowVector);
  if (iceberg_equality_visible_type_) {
    std::vector<facebook::velox::VectorPtr> visible;
    visible.reserve(iceberg_equality_visible_type_->size());
    for (size_t i = 0; i < iceberg_equality_visible_type_->size(); ++i) {
      visible.push_back(rowVector->childAt(i));
    }
    const auto size = rowVector->size();
    rowVector = std::make_shared<facebook::velox::RowVector>(
        pool_, iceberg_equality_visible_type_, rowVector->nulls(), size, std::move(visible));
  }
  if (parquet_requested_reader_type_) {
    rowVector = restoreParquetReaderProjection(std::move(rowVector));
  }

  if (source_object_identity_requested_) {
    auto requested_reader_names = output_type_->names();
    auto requested_reader_types = output_type_->children();
    if (retrieval_candidates_ && retrieval_candidates_->scores) {
      const auto score_channel = output_type_->getChildIdx(
          kMaterializedRetrievalScoreColumnName);
      requested_reader_names.erase(requested_reader_names.begin() + score_channel);
      requested_reader_types.erase(requested_reader_types.begin() + score_channel);
    }
    if (retrieval_candidates_ &&
        !output_type_->containsChild(kPhysicalRowPositionColumnName)) {
      requested_reader_names.emplace_back(kPhysicalRowPositionColumnName);
      requested_reader_types.push_back(facebook::velox::BIGINT());
    }
    rowVector = injectPhysicalSourceIdentity(
        rowVector, {current_source_id_, current_source_snapshot_, current_data_object_id_},
        facebook::velox::ROW(
            std::move(requested_reader_names),
            std::move(requested_reader_types)),
        pool_);
  }

  // Estimate bytes from the RowVector.
  auto flatSize = rowVector->estimateFlatSize();
  completed_bytes_ += flatSize;

  // A later variable-width batch can be larger than the first. Keep the
  // observed width conservative for the split, without changing its byte target.
  batch_sizer_.calibrate(static_cast<int64_t>(flatSize), static_cast<int64_t>(rowVector->size()));

  // Heuristic memory pressure check with hysteresis: halve batch size
  // above high watermark, recover below low watermark, hold steady in
  // the dead zone to prevent oscillation.
  auto* parent = pool_->parent();
  if (parent && parent->capacity() > 0) {
    double usage = static_cast<double>(parent->reservedBytes()) /
                   static_cast<double>(parent->capacity());
    batch_sizer_.adjustForMemoryPressure(usage);
  }

  // L2-7: IO latency-aware batch size scaling. High-latency storage (S3/GCS)
  // benefits from larger batches to amortize per-request overhead.
  batch_sizer_.adjustForIOLatency(io_elapsed_ms);

  // Apply deletion on the raw output before filtering evolved logical columns.
  if (retrieval_candidates_) {
    // The immutable index was built from the exact serialized split (including
    // delete metadata) and contains only live row locators. Reapplying a
    // position-delete filter after candidate compaction would use local batch
    // offsets and corrupt physical identity, so candidate filtering subsumes
    // delete filtering for this exact source snapshot.
    rowVector = applyArtifactCandidateFilter(std::move(rowVector));
    if (!rowVector || rowVector->size() == 0) {
      auto emptyVector = facebook::velox::BaseVector::create(
          output_type_, 0, pool_);
      return std::dynamic_pointer_cast<facebook::velox::RowVector>(emptyVector);
    }
  } else if (applyDeletes && !iceberg_equality_visible_type_) {
    rowVector = applyDeleteFilter(rowVector, firstPhysicalRow);
    if (!rowVector || rowVector->size() == 0) {
      // All rows deleted — return empty vector (not nullopt, which
      // signals EOF to Velox).
      auto emptyVector = facebook::velox::BaseVector::create(
          output_type_, 0, pool_);
      return std::dynamic_pointer_cast<facebook::velox::RowVector>(
          emptyVector);
    }
  }

  return applyDynamicFilters(applyPostProcessing(std::move(rowVector)));
#else
  // No DWIO support — signal split completion immediately.
  return facebook::velox::RowVectorPtr(nullptr);
#endif
}

facebook::velox::RowVectorPtr PangrovaVeloxDataSource::restoreParquetReaderProjection(
    facebook::velox::RowVectorPtr rows) {
  const auto& readerType = rows->type()->asRow();
  if (!current_reader_output_type_ ||
      readerType.names() != current_reader_output_type_->names() ||
      !readerType.equivalent(*current_reader_output_type_) ||
      rows->childrenSize() != parquet_requested_reader_type_->size()) {
    throw std::runtime_error("Parquet physical row-position reader layout differs from its projection");
  }
  const auto channel = parquet_requested_reader_type_->getChildIdx(kPhysicalRowPositionColumnName);
  std::vector<facebook::velox::VectorPtr> children;
  children.reserve(rows->childrenSize());
  for (size_t index = 0; index < rows->childrenSize(); ++index) {
    children.push_back(rows->childAt(index));
  }
  restorePhysicalRowIndexFromEnd(children, channel);
  return std::make_shared<facebook::velox::RowVector>(rows->pool(),
      parquet_requested_reader_type_, rows->nulls(), rows->size(), std::move(children));
}

facebook::velox::RowVectorPtr
PangrovaVeloxDataSource::applyArtifactCandidateFilter(
    facebook::velox::RowVectorPtr rowVector) {
  if (!retrieval_candidates_ || !rowVector) {
    return rowVector;
  }
  auto reader_type = std::dynamic_pointer_cast<const facebook::velox::RowType>(
      rowVector->type());
  const bool output_has_position =
      output_type_->containsChild(kPhysicalRowPositionColumnName);
  // The score is synthesized here. The position is supplied by DWIO and may
  // already be a requested output field; only an internal-only position adds
  // a trailing reader column.
  const size_t expected_reader_size = output_type_->size() -
      (retrieval_candidates_->scores ? 1 : 0) +
      (output_has_position ? 0 : 1);
  if (!reader_type || reader_type->size() != expected_reader_size ||
      std::count(reader_type->names().begin(), reader_type->names().end(),
          kPhysicalRowPositionColumnName) != 1) {
    throw std::runtime_error(
        "Artifact retrieval reader did not produce the physical row-position column");
  }

  const auto position_channel = reader_type->getChildIdx(kPhysicalRowPositionColumnName);
  if (reader_type->childAt(position_channel)->kind() != facebook::velox::TypeKind::BIGINT ||
      (!output_has_position && position_channel != reader_type->size() - 1)) {
    throw std::runtime_error(
        "Artifact retrieval physical row-position column has an invalid type or layout");
  }
  const size_t output_reader_size = reader_type->size() - (output_has_position ? 0 : 1);
  facebook::velox::DecodedVector positions(*rowVector->childAt(position_channel));
  facebook::velox::SelectivityVector selected(rowVector->size(), false);
  for (facebook::velox::vector_size_t row = 0; row < rowVector->size(); ++row) {
    if (positions.isNullAt(row)) {
      throw std::runtime_error(
          "Artifact retrieval physical row position must not be null");
    }
    const int64_t value = positions.valueAt<int64_t>(row);
    if (value < 0) {
      throw std::runtime_error(
          "Artifact retrieval physical row position must not be negative");
    }
    if (retrieval_candidates_->contains(static_cast<uint64_t>(value))) {
      selected.setValid(row, true);
    }
  }
  selected.updateBounds();
  const auto count = selected.countSelected();
  if (count == 0) {
    return std::dynamic_pointer_cast<facebook::velox::RowVector>(
        facebook::velox::BaseVector::create(output_type_, 0, pool_));
  }
  auto indices = facebook::velox::allocateIndices(count, pool_);
  auto* raw_indices = indices->asMutable<facebook::velox::vector_size_t>();
  facebook::velox::vector_size_t next = 0;
  selected.applyToSelected([&](auto row) { raw_indices[next++] = row; });
  std::vector<facebook::velox::VectorPtr> children(output_type_->size());
  size_t reader_channel = 0;
  for (size_t index = 0; index < output_type_->size(); ++index) {
    if (output_type_->nameOf(index) ==
        kMaterializedRetrievalScoreColumnName) {
      auto scores = facebook::velox::BaseVector::create(
          facebook::velox::DOUBLE(), count, pool_);
      auto* flat_scores = scores->asFlatVector<double>();
      for (facebook::velox::vector_size_t output_row = 0;
           output_row < count; ++output_row) {
        auto input_row = raw_indices[output_row];
        const auto position = static_cast<uint64_t>(
            positions.valueAt<int64_t>(input_row));
        auto score = retrieval_candidates_->scores->find(position);
        if (score == retrieval_candidates_->scores->end()) {
          throw std::runtime_error(
              "Selected artifact candidate has no materialized score");
        }
        flat_scores->set(output_row, score->second);
      }
      children[index] = std::move(scores);
      continue;
    }
    if (reader_channel >= output_reader_size ||
        (output_type_->nameOf(index) == kPhysicalRowPositionColumnName &&
            reader_channel != position_channel)) {
      throw std::runtime_error(
          "Artifact retrieval output column is absent from the reader schema");
    }
    children[index] = facebook::velox::BaseVector::wrapInDictionary(
        nullptr, indices, count, rowVector->childAt(reader_channel));
    ++reader_channel;
  }
  return std::make_shared<facebook::velox::RowVector>(
      pool_, output_type_, nullptr, count, std::move(children));
}

facebook::velox::RowVectorPtr PangrovaVeloxDataSource::applyPostProcessing(
    facebook::velox::RowVectorPtr rowVector) {
  // Apply Iceberg/Paimon schema evolution: column mapping and type promotion.
  // Both connectors share the same SchemaEvolution utility (R6.6, R13.4).
  // Java side populates SplitConfig.column_mappings and type_promotions from
  // the SchemaEvolution proto message — Iceberg via IcebergSplitManager field
  // ID comparison, Paimon via PaimonSplitManager DataFileMeta.schemaId() check.
  // The native side is connector-agnostic: assemble by field-ID mapping
  // before filling a missing partition column. Projecting to logical names
  // first would discard the physical name of a renamed historical field.
  // Use the reader's pre-promotion types until the planned casts below.
  if (!current_column_mappings_.empty()) {
    rowVector = applyColumnMapping(
        rowVector, current_column_mappings_,
        file_evolution_output_type_ ? file_evolution_output_type_ : output_type_, pool_,
        current_partition_values_);
  } else if (!current_partition_values_.empty()) {
    rowVector = injectPartitionColumns(
        rowVector, current_partition_values_, output_type_, pool_);
  }
  if (!current_type_promotions_.empty()) {
    rowVector = applyTypePromotion(
        rowVector, current_type_promotions_, pool_);
  }

  return rowVector;
}

facebook::velox::RowVectorPtr PangrovaVeloxDataSource::applyLanceIdentity(
    facebook::velox::RowVectorPtr rows, facebook::velox::VectorPtr positions) {
  if (!physical_lance_file_ && !source_object_identity_requested_ &&
      !output_type_->containsChild(kPhysicalRowPositionColumnName) && !retrieval_candidates_) {
    return rows;
  }
  const auto size = rows->size();
  int64_t firstPhysicalRow = 0;
  if (physical_lance_file_) {
    const auto start = lance_reader_->lastBatchRowStart();
    if (size <= 0 ||
        start > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) - static_cast<uint64_t>(size - 1)) {
      throw std::runtime_error("Physical Lance row position exceeds the signed locator bounds");
    }
    firstPhysicalRow = static_cast<int64_t>(start);
    positions = facebook::velox::BaseVector::create(facebook::velox::BIGINT(), size, pool_);
    for (facebook::velox::vector_size_t row = 0; row < size; ++row) {
      positions->asFlatVector<int64_t>()->set(row, firstPhysicalRow + row);
    }
  }
  auto names = output_type_->names();
  auto types = output_type_->children();
  const auto& inputType = rows->type()->asRow();
  if (rows->childrenSize() != inputType.size()) {
    throw std::runtime_error("Lance logical row vector does not match its declared input schema");
  }
  std::vector<facebook::velox::VectorPtr> children(output_type_->size());
  for (size_t channel = 0; channel < output_type_->size(); ++channel) {
    const auto& name = names[channel];
    if (name == kPhysicalRowPositionColumnName || isSourceIdentityConstant(name)) continue;
    const auto inputChannel = inputType.getChildIdxIfExists(name);
    if (!inputChannel || !rows->childAt(*inputChannel) ||
        !rows->childAt(*inputChannel)->type()->equivalent(*types[channel])) {
      throw std::runtime_error("Lance logical output column is absent or differs from its declared type: " + name);
    }
    children[channel] = rows->childAt(*inputChannel);
  }
  auto positionChannel = output_type_->getChildIdxIfExists(kPhysicalRowPositionColumnName);
  if (positionChannel || retrieval_candidates_) {
    if (!positions || positions->size() != size ||
        positions->typeKind() != facebook::velox::TypeKind::BIGINT ||
        (positionChannel && types[*positionChannel]->kind() != facebook::velox::TypeKind::BIGINT)) {
      throw std::runtime_error("Lance identity read did not produce exact BIGINT physical positions");
    }
    if (positionChannel) children[*positionChannel] = positions;
    else {
      names.emplace_back(kPhysicalRowPositionColumnName);
      types.push_back(facebook::velox::BIGINT());
      children.push_back(positions);
    }
  }
  for (size_t channel = 0; channel < names.size(); ++channel) {
    if (names[channel] == kSourceObjectIdColumnName) {
      children[channel] = facebook::velox::BaseVector::createConstant(
          facebook::velox::VARCHAR(), facebook::velox::variant(current_data_object_id_), size, pool_);
    } else if (names[channel] == kSourceIdColumnName || names[channel] == kSourceSnapshotColumnName) {
      const auto& value = names[channel] == kSourceIdColumnName ? current_source_id_ : current_source_snapshot_;
      if (value.empty()) throw std::runtime_error("Lance identity has no signed source authority");
      children[channel] = facebook::velox::BaseVector::createConstant(
          facebook::velox::VARCHAR(), facebook::velox::variant(value), size, pool_);
    }
  }
  rows = std::make_shared<facebook::velox::RowVector>(pool_, facebook::velox::ROW(names, types),
      nullptr, size, std::move(children));
  if (retrieval_candidates_) return applyArtifactCandidateFilter(std::move(rows));
  return physical_lance_file_ ? applyDeleteFilter(std::move(rows), firstPhysicalRow) : rows;
}

facebook::velox::RowVectorPtr
PangrovaVeloxDataSource::applyLancePostProcessing(
    facebook::velox::RowVectorPtr rowVector) {
  if (!lance_data_output_type_) {
    throw std::runtime_error("Lance logical data schema is not initialized");
  }
  rowVector = applyColumnMapping(
      rowVector, current_column_mappings_, lance_data_output_type_, pool_);
  if (!current_type_promotions_.empty()) {
    rowVector = applyTypePromotion(
        rowVector, current_type_promotions_, pool_);
  }
  return injectPartitionColumns(
      rowVector, current_partition_values_, output_type_, pool_);
}

facebook::velox::RowVectorPtr PangrovaVeloxDataSource::applyDeleteFilter(
    facebook::velox::RowVectorPtr rowVector,
    int64_t firstPhysicalRow) {
  if (delete_filters_.empty() || !rowVector || rowVector->size() == 0) {
    return rowVector;
  }

  facebook::velox::SelectivityVector rows(rowVector->size());
  for (const auto& filter : delete_filters_) {
    filter->apply(*rowVector, rows, firstPhysicalRow);
  }

  auto selected = rows.countSelected();
  if (selected == rowVector->size()) {
    return rowVector;  // No rows deleted.
  }
  if (selected == 0) {
    return nullptr;
  }

  // Compact the RowVector by selecting only the surviving rows.
  // BaseVector::wrapInDictionary on a RowVector creates a
  // DictionaryVector<ComplexType> which is NOT a RowVector subclass —
  // dynamic_pointer_cast<RowVector> would return nullptr, silently
  // dropping the entire batch. Instead, construct a new RowVector
  // with dictionary-wrapped children that preserves the RowVector type.
  auto indices = facebook::velox::allocateIndices(selected, pool_);
  auto* rawIndices = indices->asMutable<facebook::velox::vector_size_t>();
  facebook::velox::vector_size_t cnt = 0;
  rows.applyToSelected([&](auto r) { rawIndices[cnt++] = r; });

  std::vector<facebook::velox::VectorPtr> wrappedChildren(
      rowVector->childrenSize());
  for (size_t i = 0; i < rowVector->childrenSize(); ++i) {
    wrappedChildren[i] = facebook::velox::BaseVector::wrapInDictionary(
        nullptr, indices, cnt, rowVector->childAt(i));
  }
  return std::make_shared<facebook::velox::RowVector>(
      pool_, rowVector->type(), nullptr, cnt, std::move(wrappedChildren));
}

void PangrovaVeloxDataSource::addDynamicFilter(
    facebook::velox::column_index_t outputChannel,
    const std::shared_ptr<facebook::velox::common::Filter>& filter) {
  if (!filter) {
    return;
  }
  if (outputChannel >= output_type_->size()) {
    PANGROVA_LOG_ERROR << "dynamic_filter_column_out_of_bounds"
                     << " output_channel=" << outputChannel
                     << " output_type_size=" << output_type_->size();
    return;
  }
  std::lock_guard<std::mutex> lock(dynamic_filter_mutex_);
  dynamic_filters_.emplace_back(outputChannel, filter);
  rememberReaderFilterLocked(outputChannel, filter);
  has_dynamic_filters_.store(true, std::memory_order_release);
  PANGROVA_LOG_INFO << "dynamic_filter_added"
                  << " output_channel=" << outputChannel
                  << " column_name=" << output_type_->nameOf(outputChannel);
}

void PangrovaVeloxDataSource::receivePendingDynamicFilters() {
  if (task_id_.empty() || plan_node_id_.empty()) return;
  auto pending = PendingFilterRegistry::instance().readAfter(task_id_, plan_node_id_, pending_filter_cursor_);
  if (pending.empty()) return;
  std::lock_guard<std::mutex> lock(dynamic_filter_mutex_);
  for (auto& entry : pending) {
    rememberReaderFilterLocked(entry.column_index, entry.filter);
    dynamic_filters_.emplace_back(entry.column_index, std::move(entry.filter));
  }
  has_dynamic_filters_.store(true, std::memory_order_release);
}

namespace {

// Do not trust FilterKind alone: Pangrova's external SBBF filter implements a
// different representation with a Velox Bloom kind. The pinned DWIO/merge
// code can downcast based on the enum, so only concrete SDK types enter it.
bool isNativeIntegerReaderFilter(const facebook::velox::common::Filter& filter) {
  namespace common = facebook::velox::common;
  return dynamic_cast<const common::BigintRange*>(&filter) ||
      dynamic_cast<const common::BigintValuesUsingHashTable*>(&filter) ||
      dynamic_cast<const common::BigintValuesUsingBitmask*>(&filter) ||
      dynamic_cast<const common::AlwaysFalse*>(&filter);
}

bool isReaderInteger(const facebook::velox::Type& type) {
  return type.isBigint() || type.isInteger() || type.isSmallint() || type.isTinyint();
}

bool supportsReaderDynamicFilter(
    const facebook::velox::RowType& outputType,
    facebook::velox::column_index_t column,
    const std::shared_ptr<facebook::velox::common::Filter>& filter) {
  return filter && column < outputType.size() &&
      isReaderInteger(*outputType.childAt(column)) &&
      isNativeIntegerReaderFilter(*filter);
}

}  // namespace

void PangrovaVeloxDataSource::rememberReaderFilterLocked(
    facebook::velox::column_index_t column,
    const std::shared_ptr<facebook::velox::common::Filter>& filter) {
  if (!supportsReaderDynamicFilter(*output_type_, column, filter)) return;
  reader_filter_candidates_.push_back({column, filter});
  reader_filter_candidate_count_.store(
      reader_filter_candidates_.size(), std::memory_order_release);
}

void PangrovaVeloxDataSource::offerJoinReaderFilter(
    facebook::velox::column_index_t column,
    const std::shared_ptr<facebook::velox::common::Filter>& filter) {
  if (column >= output_type_->size()) return;
  std::lock_guard<std::mutex> lock(dynamic_filter_mutex_);
  auto qualified = supportsReaderDynamicFilter(*output_type_, column, filter)
      ? filter : nullptr;
  if (join_reader_filters_.empty()) {
    if (!qualified) return;
    join_reader_filters_.resize(output_type_->size());
  }
  auto& hint = join_reader_filters_[column];
  if (hint.filter == qualified) return;
  // Velox supplies the full merged predicate. A later unsupported hint
  // clears it for future splits, while the existing physical predicate (if
  // any) remains a necessary condition of the current conjunctive filter.
  const auto generation = join_reader_filter_generation_.load(std::memory_order_relaxed) + 1;
  hint = {std::move(qualified), generation};
  join_reader_filter_generation_.store(generation, std::memory_order_release);
}

void PangrovaVeloxDataSource::beginReaderDynamicFilters(
    const std::shared_ptr<facebook::velox::common::ScanSpec>& scanSpec,
    const facebook::velox::RowTypePtr& readerType,
    const facebook::velox::RowTypePtr& fileType) {
#if PANGROVA_HAS_VELOX_DWIO
  if (retrieval_candidates_ || source_object_identity_requested_ ||
      output_type_->containsChild(kPhysicalRowPositionColumnName) ||
      changelog_mode_ || !delete_filters_.empty() ||
      !current_partition_values_.empty() || !current_column_mappings_.empty() ||
      !current_type_promotions_.empty() ||
      readerType->names() != output_type_->names() ||
      !readerType->equivalent(*output_type_)) {
    return;
  }
  // Match each unique field once. Do not make an O(width²) name search
  // for wide schemas, even when no filter has arrived yet.
  std::unordered_map<std::string_view, size_t> readerCounts;
  for (const auto& name : readerType->names()) ++readerCounts[name];
  std::unordered_map<std::string_view, size_t> fileColumns;
  for (size_t column = 0; column < fileType->size(); ++column) {
    auto [it, inserted] = fileColumns.emplace(fileType->nameOf(column), column);
    if (!inserted) it->second = fileType->size();
  }
  active_reader_filter_channels_.assign(output_type_->size(), false);
  for (facebook::velox::column_index_t column = 0; column < output_type_->size(); ++column) {
    const auto& name = output_type_->nameOf(column);
    const auto& type = output_type_->childAt(column);
    const auto fileColumn = fileColumns.find(name);
    if (!isReaderInteger(*type) || fileColumn == fileColumns.end() ||
        fileColumn->second == fileType->size() ||
        !fileType->childAt(fileColumn->second)->equivalent(*type) ||
        readerCounts.at(name) != 1) {
      continue;
    }
    const auto* field = scanSpec->childByName(name);
    if (field && field->channel() == column) {
      active_reader_filter_channels_[column] = true;
    }
  }
  active_reader_scan_spec_ = scanSpec;
  reader_filter_cursor_ = 0;
  reader_join_generation_ = 0;
  refreshReaderDynamicFilters(false);
#endif
}

void PangrovaVeloxDataSource::refreshReaderDynamicFilters(bool readerOpened) {
#if PANGROVA_HAS_VELOX_DWIO
  if (!active_reader_scan_spec_ ||
      (reader_filter_cursor_ == reader_filter_candidate_count_.load(std::memory_order_acquire) &&
       reader_join_generation_ == join_reader_filter_generation_.load(std::memory_order_acquire))) {
    return;
  }
  bool changed = false;
  auto admit = [&](facebook::velox::column_index_t column,
                   const std::shared_ptr<facebook::velox::common::Filter>& filter) {
    if (!filter || !active_reader_filter_channels_[column]) return;
    auto* field = active_reader_scan_spec_->childByName(output_type_->nameOf(column));
    const auto* current = field->filter();
    if (current == filter.get()) return;
    if (!current || dynamic_cast<const facebook::velox::common::AlwaysFalse*>(filter.get())) {
      field->setFilter(filter);
    } else if (dynamic_cast<const facebook::velox::common::BigintRange*>(current) &&
               dynamic_cast<const facebook::velox::common::BigintRange*>(filter.get())) {
      // The SDK range/range intersection is exact, including nulls.
      field->setFilter(current->mergeWith(filter.get()));
    } else {
      // Other combinations retain the already-safe predicate and exact
      // logical residual. In particular never replace a static predicate
      // or assume a custom/unknown filter's merge implementation.
      return;
    }
    changed = true;
    ++dwio_reader_filter_updates_;
  };
  {
    std::lock_guard<std::mutex> lock(dynamic_filter_mutex_);
    for (; reader_filter_cursor_ < reader_filter_candidates_.size(); ++reader_filter_cursor_) {
      const auto& [column, filter] = reader_filter_candidates_[reader_filter_cursor_];
      admit(column, filter);
    }
    for (facebook::velox::column_index_t column = 0; column < join_reader_filters_.size(); ++column) {
      const auto& hint = join_reader_filters_[column];
      if (hint.generation > reader_join_generation_) admit(column, hint.filter);
    }
    reader_join_generation_ = join_reader_filter_generation_.load(std::memory_order_relaxed);
  }
  if (changed) {
    active_reader_scan_spec_->resetCachedValues(true);
    if (readerOpened) {
      velox_row_reader_->resetFilterCaches();
      ++dwio_late_filter_refreshes_;
    }
  }
#endif
}

facebook::velox::RowVectorPtr PangrovaVeloxDataSource::applyDynamicFilters(
    facebook::velox::RowVectorPtr rowVector) {
  if (!has_dynamic_filters_.load(std::memory_order_acquire)) return rowVector;
  std::vector<std::pair<facebook::velox::column_index_t,
                        std::shared_ptr<facebook::velox::common::Filter>>> filters;
  {
    std::lock_guard<std::mutex> lock(dynamic_filter_mutex_);
    filters = dynamic_filters_;
  }
  auto filtered = evaluateDynamicFilters(std::move(rowVector), filters, output_type_, pool_);
  // An empty logical batch leaves the current split open for the next read.
  return filtered ? filtered : std::dynamic_pointer_cast<facebook::velox::RowVector>(
      facebook::velox::BaseVector::create(output_type_, 0, pool_));
}

void PangrovaVeloxDataSource::setCancellationToken(folly::CancellationToken token) {
  cancellation_token_ = folly::cancellation_token_merge(std::move(token), cancellation_source_.getToken());
}

void PangrovaVeloxDataSource::setReadBudget(std::shared_ptr<resource::TaskObjectReadBudget> budget) {
  read_budget_ = std::move(budget);
}

void PangrovaVeloxDataSource::cancel() {
  cancellation_source_.requestCancellation();
}

void PangrovaVeloxDataSource::checkCancelled() const {
  // A warm page may require no backend call to observe a revoked read grant.
  if (read_budget_ && read_budget_->stopped()) {
    throw resource::ObjectReadRejected(resource::ObjectReadRejected::Reason::CANCELLED);
  }
  if (cancellation_token_.isCancellationRequested()) {
    throw std::runtime_error("Native source read cancelled");
  }
}

uint64_t PangrovaVeloxDataSource::getCompletedRows() {
  return completed_rows_;
}

uint64_t PangrovaVeloxDataSource::getCompletedBytes() {
  return completed_bytes_;
}

std::unordered_map<std::string, facebook::velox::RuntimeMetric>
PangrovaVeloxDataSource::getRuntimeStats() {
#if PANGROVA_HAS_VELOX_DWIO
  // Each completed reader contributes exactly once at EOF. Do not add
  // per-batch cumulative DWIO statistics or label them backend I/O bytes.
  auto result = dwio_runtime_stats_.toRuntimeMetricMap();
  if (dwio_reader_filter_updates_ > 0) {
    result.emplace("pangrovaDwioReaderFilterUpdates",
        facebook::velox::RuntimeMetric(dwio_reader_filter_updates_));
  }
  if (dwio_late_filter_refreshes_ > 0) {
    result.emplace("pangrovaDwioLateFilterRefreshes",
        facebook::velox::RuntimeMetric(dwio_late_filter_refreshes_));
  }
  if (dwio_reader_filtered_rows_ > 0) {
    result.emplace("pangrovaDwioReaderFilteredRows",
        facebook::velox::RuntimeMetric(dwio_reader_filtered_rows_));
  }
  return result;
#else
  return {};
#endif
}

int64_t PangrovaVeloxDataSource::estimatedRowSize() {
#if PANGROVA_HAS_VELOX_DWIO
  // Parquet's estimate refers to the file schema. Do not use it for a sparse
  // projection. Wait for a real row group so empty/all-pruned files never
  // require a row-group size lookup.
  if (velox_row_reader_ && !reader_exhausted_ && reader_has_scanned_rows_ &&
      current_reader_output_type_ && velox_reader_ &&
      current_reader_output_type_->equivalent(*velox_reader_->rowType()) &&
      current_reader_output_type_->names() == velox_reader_->rowType()->names()) {
    const auto estimate = velox_row_reader_->estimatedRowSize();
    if (estimate && *estimate > 0 &&
        *estimate <= static_cast<size_t>(std::numeric_limits<int64_t>::max())) {
      return static_cast<int64_t>(*estimate);
    }
  }
#endif
  return kUnknownRowSize;
}

// --- PangrovaVeloxConnector ---

PangrovaVeloxConnector::PangrovaVeloxConnector(
    const std::string& id,
    std::shared_ptr<const facebook::velox::config::ConfigBase> config,
    resource::ScopedSourceReaderFactory scopedSourceReaderFactory)
    : Connector(id, std::move(config)),
      scoped_source_reader_factory_(std::move(scopedSourceReaderFactory)) {}

std::unique_ptr<facebook::velox::connector::DataSource>
PangrovaVeloxConnector::createDataSource(
    const facebook::velox::RowTypePtr& outputType,
    const facebook::velox::connector::ConnectorTableHandlePtr& tableHandle,
    const facebook::velox::connector::ColumnHandleMap& columnHandles,
    facebook::velox::connector::ConnectorQueryCtx* connectorQueryCtx) {
  // ConnectorQueryCtx compatibility note (Velox v2026.04.17):
  // ConnectorQueryCtx gained new constructor parameters (PrefixSortConfig,
  // TokenProvider, CancellationToken) in recent Velox versions. This method
  // only consumes the pointer via stable accessors (memoryPool(), taskId()),
  // so no adaptation is needed here — the Velox Task framework constructs
  // ConnectorQueryCtx with the new parameters before passing it to us.

  // Extract remaining filter from PangrovaTableHandle for reader-level
  // predicate pushdown. When present, the filter is forwarded to
  // RowReaderOptions so the DWIO reader can skip row groups whose
  // statistics prove no matching rows.
  std::shared_ptr<const facebook::velox::core::ITypedExpr> remainingFilter;
  facebook::velox::RowTypePtr scanSchema;
  std::string planNodeId;
  std::shared_ptr<resource::TaskObjectReadBudget> readBudget;
  if (tableHandle) {
    auto pangrovaHandle =
        std::dynamic_pointer_cast<const PangrovaTableHandle>(tableHandle);
    if (pangrovaHandle) {
      remainingFilter = pangrovaHandle->remainingFilter();
      planNodeId = pangrovaHandle->planNodeId();
      scanSchema = pangrovaHandle->scanSchema();
      readBudget = pangrovaHandle->readBudget();
    }
  }

  // Read preferred output batch bytes. ConnectorQueryCtx does not expose
  // QueryCtx directly in this Velox version, so use the default target.
  // VeloxTaskRunner sets preferredOutputBatchBytes via QueryConfig at the
  // Task level, which propagates to the DataSource via Velox internals.
  int64_t preferredBatchBytes = kDefaultBatchTargetBytes;

  // L2-6: Read eager first stripe threshold from session properties
  // (overridable via connector.eager_first_stripe_threshold_bytes).
  int64_t eagerFirstStripeThreshold = 1L * 1024 * 1024;  // default 1MB
  auto* sessProps = connectorQueryCtx->sessionProperties();
  if (sessProps) {
    auto thresholdStr = sessProps->get<std::string>(
        "connector.eager_first_stripe_threshold_bytes", "");
    if (!thresholdStr.empty()) {
      try { eagerFirstStripeThreshold = std::stol(thresholdStr); }
      catch (...) { /* use default */ }
    }
  }

  const auto sourceType = assignedSourceType(outputType, columnHandles);
  auto source = std::make_unique<PangrovaVeloxDataSource>(
      connectorQueryCtx->memoryPool(), sourceType,
      scanSchema,
      connectorQueryCtx->taskId(),
      planNodeId,
      assignedSourceFilter(remainingFilter, outputType, sourceType),
      preferredBatchBytes,
      eagerFirstStripeThreshold,
      connectorQueryCtx->expressionEvaluator(), connectorConfig(), scoped_source_reader_factory_);
  source->setCancellationToken(connectorQueryCtx->cancellationToken());
  source->setReadBudget(std::move(readBudget));
  return std::make_unique<ColumnAssignmentDataSource>(
      std::move(source), outputType, sourceType);
}

std::unique_ptr<facebook::velox::connector::DataSink>
PangrovaVeloxConnector::createDataSink(
    facebook::velox::RowTypePtr inputType,
    facebook::velox::connector::ConnectorInsertTableHandlePtr
        connectorInsertTableHandle,
    facebook::velox::connector::ConnectorQueryCtx* connectorQueryCtx,
    facebook::velox::connector::CommitStrategy commitStrategy) {
  // Task-owned write sinks consume the same Velox output queue concurrently
  // with the producer. Native format writers publish typed commit metadata;
  // connector-owned sessions receive the canonical stream through JNI. This
  // connector does not register a second Velox DataSink execution path.
  throw pangrova::executor::NativeUnsupportedFeatureException(
      "write_path",
      /*connectorType=*/"pangrova",
      /*splitId=*/"");
}

}  // namespace pangrova::velox
