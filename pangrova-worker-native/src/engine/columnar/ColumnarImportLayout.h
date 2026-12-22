#pragma once

#include <arrow/memory_pool.h>
#include <arrow/record_batch.h>
#include <cstdint>

#include <memory>

namespace pangrova::columnar {
// New offsets are layout allocations, not copied value payloads. Bitmap copies
// are counted only when a sliced input requires bit alignment; recoded
// Dictionary index/validity and exact Date64 day conversions count as copied
// physical bytes.
struct ColumnarImportUsage {
  uint64_t allocatedOffsetBytes = 0;
  uint64_t copiedBytes = 0;
};

// Normalize Arrow layouts unsupported by the task vector importer, without SQL
// type interpretation. Temporal representations are converted only when exact
// (e.g. Date64 whole days into Native Date32). Field names, nullability and
// metadata retain their authority.
// Production callers supply their actual task-owned ColumnarMemoryPool; the
// Arrow-only layout code depends on its explicit allocator owner, not Velox.
arrow::Result<std::shared_ptr<arrow::Schema>> normalizeImportSchema(
    const arrow::Schema& schema);
arrow::Result<std::shared_ptr<arrow::RecordBatch>> normalizeImportLayout(
    const arrow::RecordBatch& batch,
    const std::shared_ptr<arrow::MemoryPool>& pool,
    ColumnarImportUsage& usage);
}  // namespace pangrova::columnar
