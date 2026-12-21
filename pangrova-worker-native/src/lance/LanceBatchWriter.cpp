// LanceBatchWriter: Implementation of Lance file format writer via C FFI.
//
// Data flow: Velox RowVector → Arrow C Data Interface export → Lance C FFI write.
//
// The Arrow export uses Velox's exportToArrow() which produces ArrowArray and
// ArrowSchema structs. These are passed directly to lance_ffi_writer_write_batch()
// which takes ownership of the ArrowArray data (caller must not release).
//
// Error handling: all Lance C FFI calls check return codes. On failure,
// lance_ffi_last_error() provides the error message, wrapped in std::runtime_error.

#include "lance/LanceBatchWriter.h"

#include <stdexcept>
#include <string>
#include <utility>

#include <arrow/c/abi.h>
#include <arrow/c/bridge.h>
#include "engine/velox/serde/CanonicalArrowSchema.h"

#include "velox/vector/ComplexVector.h"
#include "velox/vector/LazyVector.h"
#include "velox/vector/SelectivityVector.h"
#include "velox/vector/arrow/Bridge.h"

#include "lance_c_ffi.h"
#include "lance/LanceStorageContext.h"
#include "lance/LanceDatasetPublication.h"
#include "engine/observability/PangrovaLog.h"
#include "engine/write/WriteArrowExport.h"

namespace pangrova::lance {

namespace {

struct ReturnedFragment {
  LanceCBuffer value{};
  ~ReturnedFragment() { lance_ffi_buffer_free(value); }
};

}  // namespace

LanceBatchWriter::LanceBatchWriter(
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
    const facebook::velox::RowTypePtr& outputType,
    const LanceWriterConfig& config)
    : pool_(std::move(pool)),
      output_type_(outputType),
      config_(config),
      writer_handle_(nullptr) {
  if (!pool_) {
    throw std::runtime_error(
        "LanceBatchWriter: memory pool must not be null");
  }
  if (!output_type_) {
    throw std::runtime_error(
        "LanceBatchWriter: output type must not be null");
  }
  if (config_.outputPath.empty()) {
    throw std::runtime_error(
        "LanceBatchWriter: output path must not be empty");
  }
  if (config_.writeId.empty()) {
    throw std::runtime_error("LanceBatchWriter: writeId must not be empty");
  }
  if (config_.tenantId.empty() || config_.generation.empty() ||
      config_.transactionStagingPrefix.empty()) {
    throw std::runtime_error(
        "LanceBatchWriter: tenant, generation, and transaction staging prefix are required");
  }
  if (config_.taskAttempt.empty()) {
    throw std::runtime_error("LanceBatchWriter: taskAttempt must not be empty");
  }
  if ((config_.operation == LanceWriteOperation::kCreate &&
       config_.expectedReadVersion != 0) ||
      (config_.operation != LanceWriteOperation::kCreate &&
       config_.expectedReadVersion == 0)) {
    throw std::runtime_error(
        "LanceBatchWriter: CREATE requires version 0 and APPEND/OVERWRITE require a non-zero version");
  }

  exportSchemaToArrow();
}

LanceBatchWriter::~LanceBatchWriter() {
  if (writer_handle_) {
    try { close(); }
    catch (const std::exception& error) {
      PANGROVA_LOG(ERROR) << "event=dataset_write_cleanup_failed error=" << error.what();
      // Disposing the joined host handle does not acknowledge SDK cleanup.
      if (lance_ffi_writer_destroy(static_cast<LanceCWriter*>(writer_handle_)) != 0) {
        const auto* diagnostic = lance_ffi_last_error();
        PANGROVA_LOG(ERROR) << "event=dataset_write_owner_release_failed error="
                            << (diagnostic ? diagnostic : "missing FFI diagnostic");
      }
      writer_handle_ = nullptr;
    }
  }
}

void LanceBatchWriter::close() {
  if (!writer_handle_) return;
  LanceCWriteDrainEvidence evidence{};
  auto* handle = static_cast<LanceCWriter*>(writer_handle_);
  const auto status = lance_ffi_writer_drain(handle, &evidence);
  encoders_joined_ = evidence.encoders_and_uploads_joined == 1;
  private_stage_cleaned_ = evidence.private_stage_cleaned == 1;
  if (status != 0) {
    const auto* error = lance_ffi_last_error();
    throw std::runtime_error(std::string("Dataset writer drain: ") + (error ? error : "missing FFI diagnostic"));
  }
  releaseDrained();
}

void LanceBatchWriter::releaseDrained() {
  if (!writer_handle_) return;
  if (!isDrainedAndCleaned()) throw std::runtime_error("Dataset writer owners have not actually drained");
  if (lance_ffi_writer_destroy(static_cast<LanceCWriter*>(writer_handle_)) != 0) {
    const auto* error = lance_ffi_last_error();
    throw std::runtime_error(std::string("Dataset writer destroy: ") + (error ? error : "missing FFI diagnostic"));
  }
  writer_handle_ = nullptr;
}

void LanceBatchWriter::exportSchemaToArrow() {
  if (lance_ffi_abi_version() != PANGROVA_LANCE_C_FFI_ABI_VERSION) {
    throw std::runtime_error("Lance C FFI ABI version mismatch");
  }
  if (lance_ffi_runtime_init() != 0) {
    const char* error = lance_ffi_last_error();
    throw std::runtime_error(
        std::string("Lance FFI runtime initialization failed") +
        (error == nullptr ? "" : std::string(": ") + error));
  }

  // Create an empty vector with the output schema to export the ArrowSchema.
  auto emptyVector =
      facebook::velox::BaseVector::create(output_type_, 0, pool_.get());

  columnar::ArrowCData exported;
  ArrowOptions options;
  options.flattenDictionary = true;
  options.flattenConstant = true;
  facebook::velox::exportToArrow(emptyVector, exported.schema, options);

  // Computed ROW children can retain Velox's ordinal field names. Keep the
  // admitted target layout independently of those per-batch vector names.
  for (const auto& child : output_type_->children()) {
    if (child->size() != 0 && !config_.realtimeEventSchema) {
      nested_schema_ = velox::exportArrowRecordBatch(
          std::static_pointer_cast<facebook::velox::RowVector>(emptyVector), pool_.get())->schema();
      break;
    }
  }
  columnar::ArrowCData exact;
  ArrowSchema* selected = &exported.schema;
  if (config_.realtimeEventSchema) {
    if (config_.operation != LanceWriteOperation::kCreate ||
        LanceDatasetPublication::realtimeEventTableSchema(exported.schema, exact.schema) != config_.schemaFenceSha256) {
      throw std::invalid_argument("Original realtime CREATE physical schema differs");
    }
    selected = &exact.schema;
  }
  LanceStorageContext storage(config_.storageBinding);
  auto* writer = lance_ffi_writer_open(storage.get(),
      config_.outputPath.c_str(),
      selected,
      static_cast<int32_t>(config_.operation),
      config_.expectedReadVersion,
      reinterpret_cast<const uint8_t*>(config_.acceptedBaseSnapshot.data()),
      config_.acceptedBaseSnapshot.size(),
      config_.schemaFenceSha256.data(),
      config_.schemaFenceSha256.size(),
      config_.writeId.c_str(),
      config_.tenantId.c_str(),
      config_.generation.c_str(),
      config_.transactionStagingPrefix.c_str(),
      config_.taskAttempt.data(),
      config_.taskAttempt.size());

  if (!writer) {
    const char* err = lance_ffi_last_error();
    std::string msg = "LanceBatchWriter: failed to open writer for path=";
    msg += config_.outputPath;
    if (err) {
      msg += " error=";
      msg += err;
    }
    throw std::runtime_error(msg);
  }

  writer_handle_ = writer;
}

void LanceBatchWriter::writeBatch(const facebook::velox::RowVectorPtr& batch) {
  if (config_.realtimeEventSchema && batch && batch->size() != 0) {
    throw std::invalid_argument("Realtime event CREATE must be empty");
  }
  if (!batch) {
    throw std::runtime_error(
        "LanceBatchWriter::writeBatch: batch must not be null");
  }
  if (!writer_handle_) {
    throw std::runtime_error(
        "LanceBatchWriter::writeBatch: writer is not open");
  }
  if (finished_) {
    throw std::runtime_error(
        "LanceBatchWriter::writeBatch: writer already finished");
  }

  facebook::velox::LazyVector::ensureLoadedRows(
      batch, facebook::velox::SelectivityVector(batch->size()));
  columnar::ArrowCData exported;
  // Use the same canonical C Data transport as the physical Lance writer
  // and Java DML stream, after recursively normalizing write encodings.
  if (nested_schema_) {
    auto normalized = std::static_pointer_cast<facebook::velox::RowVector>(write::prepareWriteArrowExport(batch));
    auto physical = velox::exportArrowRecordBatch(normalized, pool_.get());
    auto named = velox::bindCanonicalArrowSchema(physical, nested_schema_);
    const auto status = arrow::ExportRecordBatch(*named, &exported.array, &exported.schema);
    if (!status.ok()) {
      throw std::runtime_error("Lance nested batch export failed: " + status.ToString());
    }
  } else {
    write::exportWriteArrowCData(batch, pool_.get(), exported);
  }

  // lance_ffi_writer_write_batch takes ownership of arrowArray data.
  // The FFI clears its ownership slot on both success and failure.
  int32_t rc = lance_ffi_writer_write_batch(
      static_cast<LanceCWriter*>(writer_handle_),
      &exported.array,
      &exported.schema);

  if (rc != 0) {
    const char* err = lance_ffi_last_error();
    std::string msg = "LanceBatchWriter::writeBatch: write failed";
    if (err) {
      msg += " error=";
      msg += err;
    }
    throw std::runtime_error(msg);
  }

  stats_.rowsWritten += batch->size();
  stats_.bytesWritten += batch->estimateFlatSize();
  stats_.batchesWritten++;
}

std::vector<uint8_t> LanceBatchWriter::finish() {
  if (!writer_handle_) {
    throw std::runtime_error(
        "LanceBatchWriter::finish: writer is not open");
  }
  if (finished_) {
    throw std::runtime_error(
        "LanceBatchWriter::finish: writer already finished");
  }

  ReturnedFragment returned;
  int32_t rc = lance_ffi_writer_finish(
      static_cast<LanceCWriter*>(writer_handle_), &returned.value);

  if (rc != 0) {
    const char* err = lance_ffi_last_error();
    std::string msg = "LanceBatchWriter::finish: finalize failed";
    if (err) {
      msg += " error=";
      msg += err;
    }
    throw std::runtime_error(msg);
  }

  const auto& fragment = returned.value;
  if (fragment.data == nullptr || fragment.len == 0) {
    throw std::runtime_error(
        "LanceBatchWriter::finish: empty commit metadata");
  }
  std::vector<uint8_t> metadata(fragment.data, fragment.data + fragment.len);
  finished_ = true;
  close();
  return metadata;
}

}  // namespace pangrova::lance
