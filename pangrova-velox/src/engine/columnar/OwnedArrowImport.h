#pragma once

#include <arrow/memory_pool.h>
#include <arrow/record_batch.h>
#include <arrow/result.h>

#include "engine/columnar/ArrowCData.h"

namespace pangrova::columnar {

// Consumes one foreign C Data record batch and copies its actual buffers into
// the caller's already admitted allocator. Foreign data is released before
// return; no Java-owned buffer survives the Native input callback.
arrow::Result<std::shared_ptr<arrow::RecordBatch>> copyImportedArrowBatch(
    ArrowCData& data, arrow::MemoryPool* pool, int64_t maxBytes);

}  // namespace pangrova::columnar
