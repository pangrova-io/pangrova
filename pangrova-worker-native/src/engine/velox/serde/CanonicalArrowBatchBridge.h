#pragma once

#include <arrow/record_batch.h>
#include "engine/columnar/ArrowCData.h"
#include "velox/vector/ComplexVector.h"

namespace pangrova::velox {

// Shared C Data transport for callers that have already normalized their
// physical vector encodings. The fresh owner retains both exported slots until
// the downstream Arrow/SDK consumer takes ownership.
void exportCanonicalArrowCData(const facebook::velox::VectorPtr& normalized,
    facebook::velox::memory::MemoryPool* pool, columnar::ArrowCData& data);

void validateArrowExportTypes(const facebook::velox::RowVectorPtr& vector);

// The C Data bridge retains eligible Velox buffers and exports a canonical,
// non-dictionary Arrow batch. The caller admits exact names and required values.
std::shared_ptr<arrow::RecordBatch> exportArrowRecordBatch(
    const facebook::velox::RowVectorPtr& vector, facebook::velox::memory::MemoryPool* pool);

facebook::velox::RowVectorPtr importArrowRecordBatch(
    const arrow::RecordBatch& batch, facebook::velox::memory::MemoryPool* pool);

}  // namespace pangrova::velox
