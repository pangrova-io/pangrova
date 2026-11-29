#pragma once

#include "engine/columnar/CanonicalBatchStream.h"

namespace pangrova::write {

// Arrow Java rounds a body above 8 MiB to a 16 MiB buffer. Keep room in the
// 16 MiB decode grant for framing and the remaining stream reader allocations.
inline constexpr int64_t kWriteBatchWireBytes = 8LL * 1024 * 1024;

// Applies the synchronous JNI write boundary's dimensions/plain-vector
// contract, then uses the sole canonical Arrow stream codec and task allocator.
arrow::Result<std::shared_ptr<arrow::Buffer>> encodeWriteBatch(
    const arrow::RecordBatch& batch,
    const std::shared_ptr<memory::ColumnarMemoryPool>& pool);

}  // namespace pangrova::write
