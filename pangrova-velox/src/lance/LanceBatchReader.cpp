// LanceBatchReader: Implementation of Lance file reading via Lance C FFI.
// See LanceBatchReader.h for class documentation.

#include "lance/LanceBatchReader.h"

#include <memory>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <unordered_set>

#include <arrow/c/abi.h>
#include <arrow/c/bridge.h>
#include <arrow/device.h>
#include <arrow/util/byte_size.h>

#include "velox/vector/arrow/Bridge.h"

#include "lance_c_ffi.h"
#include "lance/LanceStorageContext.h"
#include "lance/LanceSelectedPartitionReader.h"
#include "engine/columnar/ArrowCData.h"
#include "engine/columnar/ColumnarImportLayout.h"
#include "engine/memory/ColumnarMemoryPool.h"
#include "engine/observability/ColumnarReadMetrics.h"

namespace pangrova::lance {

namespace {

constexpr std::string_view kDatasetRowPosition = "$pangrova$row_position";
constexpr std::string_view kStableRowId = "$pangrova$stable_row_id";

void ensureLanceRuntime() {
  // Rust owns one process-wide runtime shared by all handles. Initialize it
  // once without inventing a per-thread lifecycle that the FFI does not have.
  static std::once_flag initialized;
  std::call_once(initialized, [] {
    if (lance_ffi_abi_version() != PANGROVA_LANCE_C_FFI_ABI_VERSION) {
      throw std::runtime_error("Lance C FFI ABI version mismatch");
    }
    if (lance_ffi_runtime_init() != 0) {
      const char* error = lance_ffi_last_error();
      throw std::runtime_error(
          std::string("Lance FFI runtime initialization failed") +
          (error == nullptr ? "" : std::string(": ") + error));
    }
  });
}

facebook::velox::RowTypePtr importDatasetType(ArrowSchema& schema) {
  auto imported = arrow::ImportSchema(&schema);
  if (!imported.ok()) throw std::runtime_error(imported.status().ToString());
  auto normalized = columnar::normalizeImportSchema(**imported);
  if (!normalized.ok()) throw std::runtime_error(normalized.status().ToString());
  auto exported = arrow::ExportSchema(**normalized, &schema);
  if (!exported.ok()) throw std::runtime_error(exported.ToString());
  auto type = facebook::velox::importFromArrow(schema);
  auto rowType =
      std::dynamic_pointer_cast<const facebook::velox::RowType>(type);
  if (!rowType || rowType->size() == 0) {
    throw std::runtime_error(
        "LanceBatchReader: dataset schema must be a non-empty row");
  }
  return rowType;
}

facebook::velox::RowTypePtr readDatasetType(LanceCReader* reader) {
  columnar::ArrowCData data;
  if (lance_ffi_reader_schema(reader, &data.schema) != 0) {
    const char* error = lance_ffi_last_error();
    throw std::runtime_error(
        std::string("LanceBatchReader: failed to read dataset schema") +
        (error == nullptr ? "" : std::string(": ") + error));
  }
  return importDatasetType(data.schema);
}

// The ordinary accepted Dataset scanner already exposes a catalog-pinned
// visible-row position projection; use it as a cheap row-count carrier when
// no actual user column is needed. The independent physical FILE path has no
// such projection. Preserve the ordinary carrier for colliding schema names.
facebook::velox::RowTypePtr rowCountCarrier(
    const facebook::velox::RowTypePtr& datasetType, bool exactPhysicalFile) {
  if (!exactPhysicalFile && !datasetType->containsChild(kDatasetRowPosition) &&
      !datasetType->containsChild("_rowaddr")) {
    return facebook::velox::ROW(
        {std::string(kDatasetRowPosition)}, {facebook::velox::BIGINT()});
  }
  return facebook::velox::ROW(
      {datasetType->nameOf(0)}, {datasetType->childAt(0)});
}

facebook::velox::RowTypePtr resolvePhysicalProjection(
    const facebook::velox::RowTypePtr& requestedType,
    const facebook::velox::RowTypePtr& datasetType,
    const std::vector<std::string>& projectedColumns, bool exactPhysicalFile) {
  if (projectedColumns.empty()) {
    if (requestedType->size() == 0) {
      return rowCountCarrier(datasetType, exactPhysicalFile);
    }
    return datasetType;
  }
  if (projectedColumns.size() != requestedType->size()) {
    throw std::invalid_argument(
        "LanceBatchReader: projection and requested type size differ");
  }

  std::vector<std::string> names;
  std::vector<facebook::velox::TypePtr> types;
  names.reserve(projectedColumns.size());
  types.reserve(projectedColumns.size());
  for (size_t index = 0; index < projectedColumns.size(); ++index) {
    const auto& name = projectedColumns[index];
    if ((name == kDatasetRowPosition || name == kStableRowId) && !exactPhysicalFile) {
      if (datasetType->containsChild(name) ||
          requestedType->childAt(index)->kind() != facebook::velox::TypeKind::BIGINT) {
        throw std::invalid_argument("Dataset row metadata requires an unambiguous reserved BIGINT column");
      }
      names.push_back(name);
      types.push_back(facebook::velox::BIGINT());
      continue;
    }
    if (!datasetType->containsChild(name)) {
      if (exactPhysicalFile) throw std::invalid_argument("Physical Lance file lacks schema-owned column '" + name + "'");
      continue;
    }
    const auto physicalIndex = datasetType->getChildIdx(name);
    const auto& actualType = datasetType->childAt(physicalIndex);
    if (!actualType->equivalent(*requestedType->childAt(index))) {
      throw std::runtime_error(
          "LanceBatchReader: physical type mismatch for column '" + name +
          "': dataset=" + actualType->toString() +
          ", planned=" + requestedType->childAt(index)->toString());
    }
    names.push_back(name);
    types.push_back(actualType);
  }

  // The connector drops this internal carrier when materializing its
  // logical schema, preserving the count of actually visible SDK rows.
  if (names.empty()) {
    return rowCountCarrier(datasetType, exactPhysicalFile);
  }
  return facebook::velox::ROW(std::move(names), std::move(types));
}

// The table handle still owns the full pre-optimization STRUCT. Translate a
// strict named subsequence back into its original ordinals only after checking
// the complete physical tree against the handle, including nested names.
void restrictStructChildren(LanceSelectedPartitionReader& cursor,
    const facebook::velox::RowTypePtr& original, const facebook::velox::RowTypePtr& requested) {
  uint32_t pairs[256][2];
  size_t count = 0;
  for (uint32_t root = 0; root < requested->size(); ++root) {
    const auto& field = original->childAt(root);
    const auto& narrowed = requested->childAt(root);
    if (*field == *narrowed) continue;
    if (!field->isRow() || !narrowed->isRow() || !narrowed->size() ||
        narrowed->size() >= field->size() || count + narrowed->size() > std::size(pairs)) {
      throw std::invalid_argument("Selected projection must preserve each STRUCT root");
    }
    const auto& all = field->asRow();
    const auto& selected = narrowed->asRow();
    if (std::unordered_set<std::string>(all.names().begin(), all.names().end()).size() != all.size()) {
      throw std::invalid_argument("Ambiguous original STRUCT child name");
    }
    uint32_t ordinal = 0;
    for (uint32_t i = 0; i < selected.size(); ++i) {
      while (ordinal < all.size() && all.nameOf(ordinal) != selected.nameOf(i)) ++ordinal;
      if (ordinal == all.size() || !(*all.childAt(ordinal) == *selected.childAt(i))) {
        throw std::invalid_argument("Selected STRUCT child differs from the accepted field");
      }
      pairs[count][0] = root;
      pairs[count++][1] = ordinal++;
    }
  }
  cursor.projectStructChildren(pairs, count);
}

}  // namespace

LanceBatchReader::LanceBatchReader(
    facebook::velox::memory::MemoryPool* pool,
    const facebook::velox::RowTypePtr& outputType,
    const std::string& filePath,
    uint64_t version,
    const std::vector<std::string>& projectedColumns,
    const std::string& storageBinding,
    const std::string& fileScanDetail,
    uint64_t physicalFileSize)
    : lance_reader_handle_(nullptr),
      pool_(pool),
      output_type_(outputType) {
  if (!pool) {
    throw std::invalid_argument(
        "LanceBatchReader: memory pool must not be null");
  }
  if (!outputType) {
    throw std::invalid_argument(
        "LanceBatchReader: outputType must not be null");
  }
  if (filePath.empty()) {
    throw std::invalid_argument(
        "LanceBatchReader: filePath must not be empty");
  }
  if (version == 0) {
    throw std::invalid_argument(
        "LanceBatchReader: version must be non-zero");
  }
  if (outputType->containsChild(kDatasetRowPosition) && projectedColumns.empty()) {
    throw std::invalid_argument("Dataset physical position requires an explicit metadata projection");
  }

  ensureLanceRuntime();
  columnar_pool_ = std::make_shared<memory::ColumnarMemoryPool>(pool->shared_from_this());

  LanceStorageContext storage(storageBinding);
  lance_reader_handle_.reset(lance_ffi_reader_open(
      storage.get(), filePath.c_str(), version,
      reinterpret_cast<const uint8_t*>(fileScanDetail.data()),
      fileScanDetail.size(), physicalFileSize));
  if (!lance_reader_handle_) {
    const char* err = lance_ffi_last_error();
    std::ostringstream msg;
    msg << "LanceBatchReader: failed to open Lance dataset at '"
        << filePath << "'";
    if (err) {
      msg << ": " << err;
    }
    throw std::runtime_error(msg.str());
  }

  output_type_ = resolvePhysicalProjection(
      outputType, readDatasetType(lance_reader_handle_.get()), projectedColumns,
      physicalFileSize > 0);

  // Apply only the projection columns proven present in the physical schema.
  if (!projectedColumns.empty() || outputType->size() == 0) {
    std::vector<const char*> columnNames;
    columnNames.reserve(output_type_->size());
    for (uint32_t index = 0; index < output_type_->size(); ++index) {
      columnNames.push_back(output_type_->nameOf(index).c_str());
    }
    int32_t rc = lance_ffi_reader_set_projection(
        lance_reader_handle_.get(), columnNames.data(), columnNames.size());
    if (rc != 0) {
      const char* err = lance_ffi_last_error();
      std::ostringstream msg;
      msg << "LanceBatchReader: failed to set column projection";
      if (err) {
        msg << ": " << err;
      }
      throw std::runtime_error(msg.str());
    }
  }
}

LanceBatchReader::LanceBatchReader(facebook::velox::memory::MemoryPool* pool,
    const facebook::velox::RowTypePtr& exactPhysicalType,
    std::unique_ptr<LanceSelectedPartitionReader> selectedCursor,
    const facebook::velox::RowTypePtr& originalScan)
    : selected_cursor_(std::move(selectedCursor)), pool_(pool), output_type_(exactPhysicalType) {
  if (!pool_ || !output_type_ || output_type_->size() == 0 || !selected_cursor_) {
    throw std::invalid_argument("Selected Lance reader requires its exact physical projection and task pool");
  }
  if (output_type_->names() != selected_cursor_->projection()) {
    throw std::invalid_argument("Selected Lance projection differs from the original planned ordinal names");
  }
  columnar_pool_ = std::make_shared<memory::ColumnarMemoryPool>(pool_->shared_from_this());
  columnar::ArrowCData data;
  selected_cursor_->schema(&data.schema);
  const bool narrowed = originalScan && originalScan->names() == output_type_->names() &&
      !originalScan->equivalent(*output_type_);
  const auto& complete = narrowed ? originalScan : output_type_;
  auto physicalType = resolvePhysicalProjection(complete, importDatasetType(data.schema),
      output_type_->names(), false);
  if (physicalType->names() != complete->names() || !physicalType->equivalent(*complete)) {
    throw std::runtime_error("Selected Lance schema differs from the frozen physical projection");
  }
  if (narrowed) {
    if (!(*physicalType == *complete)) {
      throw std::runtime_error("Selected STRUCT field identity differs from the accepted manifest");
    }
    restrictStructChildren(*selected_cursor_, physicalType, output_type_);
  }
  selected_cursor_->requireActive();
}

void LanceBatchReader::ReaderDeleter::operator()(LanceCReader* reader) const noexcept {
  lance_ffi_reader_close(reader);
}

LanceBatchReader::~LanceBatchReader() {
  lance_reader_handle_.reset();
}

bool LanceBatchReader::hasNext() const {
  if (failure_) std::rethrow_exception(failure_);
  return !exhausted_;
}

uint64_t LanceBatchReader::lastBatchRowStart() const {
  if (failure_) std::rethrow_exception(failure_);
  if (selected_cursor_) {
    throw std::logic_error("Selected Lance partition exposes its exact row-position projection, not a file offset");
  }
  uint64_t position = 0;
  if (lance_ffi_reader_last_batch_row_start(lance_reader_handle_.get(), &position) != 0) {
    const auto* error = lance_ffi_last_error();
    throw std::runtime_error(std::string("Physical file row position failed: ") +
        (error ? error : "missing FFI error"));
  }
  return position;
}

facebook::velox::RowVectorPtr LanceBatchReader::next(uint64_t maxRows) {
  if (failure_) std::rethrow_exception(failure_);
  if (exhausted_) return nullptr;
  // The ABI validates this before any source work. Keep a bad batch-size
  // request retryable, including after an earlier successful batch.
  if (maxRows > PANGROVA_LANCE_C_FFI_MAX_BATCH_ROWS) {
    throw std::runtime_error(
        "max_rows exceeds the Lance FFI limit of " +
        std::to_string(PANGROVA_LANCE_C_FFI_MAX_BATCH_ROWS));
  }

  try {
    columnar::ArrowCData data;
    const int32_t rc = selected_cursor_ ? selected_cursor_->next(maxRows, &data.array, &data.schema)
        : lance_ffi_reader_next(lance_reader_handle_.get(), &data.array, &data.schema, maxRows);
    if (rc == 0) {
      exhausted_ = true;
      return nullptr;
    }
    if (rc != 1) {
      const char* error = lance_ffi_last_error();
      throw std::runtime_error(
          std::string("LanceBatchReader: error reading next batch") +
          (error == nullptr ? "" : std::string(": ") + error));
    }

    const auto emittedRows = data.array.length;
    if (emittedRows <= 0 ||
        static_cast<uint64_t>(emittedRows) > PANGROVA_LANCE_C_FFI_MAX_BATCH_ROWS ||
        (maxRows != 0 && static_cast<uint64_t>(emittedRows) > maxRows)) {
      throw std::runtime_error("Lance FFI successful batch violates the non-empty row bound");
    }
    // Rust has already consumed this batch. Import, normalization, layout,
    // task allocator or final schema errors cannot be retried on this cursor.
    auto rows = importBatch(data);
    if (rows->size() != emittedRows) {
      throw std::runtime_error("Lance Arrow import changed the emitted row count");
    }
    if (selected_cursor_) selected_cursor_->requireActive();
    return rows;
  } catch (...) {
    failure_ = std::current_exception();
    lance_reader_handle_.reset();
    selected_cursor_.reset();
    throw;
  }
}

facebook::velox::RowVectorPtr LanceBatchReader::importBatch(
    columnar::ArrowCData& data) {
  auto& arrowArray = data.array;
  auto& arrowSchema = data.schema;
  auto imported = arrow::ImportRecordBatch(&arrowArray, &arrowSchema);
  if (!imported.ok()) throw std::runtime_error(imported.status().ToString());
  columnar::ColumnarImportUsage usage;
  if (selected_cursor_) {
    // SDK memory windows belong to the cursor, not exported Velox buffers.
    // Copy selected output to the already governed task pool before handing
    // it off. Ordinary all-compatible zero-copy conversion is unchanged.
    auto owned = (*imported)->CopyTo(arrow::CPUDevice::memory_manager(columnar_pool_.get()));
    if (!owned.ok()) throw std::runtime_error(owned.status().ToString());
    const auto copied = arrow::util::TotalBufferSize(**owned);
    if (copied > 0) {
      columnar_copied_bytes_ += static_cast<uint64_t>(copied);
      observability::recordColumnarReadUsage(static_cast<uint64_t>(copied), 0);
    }
    imported = memory::retainColumnarBatch(*owned, columnar_pool_);
  }
  auto converted = columnar::normalizeImportLayout(**imported, columnar_pool_, usage);
  // Report completed allocations/copies even when a later column rejects input.
  columnar_copied_bytes_ += usage.copiedBytes;
  columnar_offset_bytes_ += usage.allocatedOffsetBytes;
  // Driver's operator scope owns these deltas even if conversion throws or a
  // split/MOR reader is discarded. Offset construction is not a payload copy.
  observability::recordColumnarReadUsage(usage.copiedBytes, usage.allocatedOffsetBytes);
  if (!converted.ok()) throw std::runtime_error(converted.status().ToString());
  auto exported = arrow::ExportRecordBatch(**converted, &arrowArray, &arrowSchema);
  if (!exported.ok()) throw std::runtime_error(exported.ToString());
  // Ownership must transfer on entry, including a failing task allocation.
  auto baseVector = facebook::velox::importFromArrowAsOwner(
      arrowSchema, arrowArray, pool_);
  auto rowVector =
      std::dynamic_pointer_cast<facebook::velox::RowVector>(baseVector);
  if (!rowVector) {
    throw std::runtime_error(
        "LanceBatchReader: Arrow batch root must be a row/struct");
  }
  auto actualType =
      std::dynamic_pointer_cast<const facebook::velox::RowType>(rowVector->type());
  bool schemaMatches = actualType && actualType->size() == output_type_->size();
  for (uint32_t i = 0; schemaMatches && i < output_type_->size(); ++i) {
    schemaMatches = actualType->nameOf(i) == output_type_->nameOf(i) &&
        actualType->childAt(i)->equivalent(*output_type_->childAt(i));
  }
  if (!schemaMatches) {
    throw std::runtime_error(
        "LanceBatchReader: projected Arrow schema differs from the planned output type");
  }
  return rowVector;
}

}  // namespace pangrova::lance
