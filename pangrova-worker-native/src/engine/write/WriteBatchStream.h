#pragma once

#include "engine/columnar/CanonicalBatchStream.h"

namespace pangrova::write {

// A complete write upcall must fit the JVM's per-batch Arrow decode allocator.
inline constexpr int64_t kWriteBatchDecodeBytes = 16LL * 1024 * 1024;

// Applies the synchronous JNI write boundary's dimensions/plain-vector
// contract, then uses the sole canonical Arrow stream codec and task allocator.
arrow::Result<std::shared_ptr<arrow::Buffer>> encodeWriteBatch(
    const arrow::RecordBatch& batch,
    const std::shared_ptr<memory::ColumnarMemoryPool>& pool);

}  // namespace pangrova::write
