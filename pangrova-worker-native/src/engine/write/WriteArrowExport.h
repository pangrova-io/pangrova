#pragma once

#include "engine/velox/serde/CanonicalArrowBatchBridge.h"

#include "velox/vector/BaseVector.h"
#include "velox/vector/ComplexVector.h"

namespace pangrova::write {

// Velox's Arrow bridge can flatten top-level encodings, but rejects a nested
// dictionary whose wrapped vector is itself encoded. DML ARRAY/ROW expressions
// may produce exactly that shape. Normalize recursively before Arrow export.
inline facebook::velox::VectorPtr prepareWriteArrowExport(
    const facebook::velox::RowVectorPtr& batch) {
  facebook::velox::VectorPtr normalized = batch;
  facebook::velox::BaseVector::flattenVector(normalized);
  return normalized;
}

// Keep the recursive DML normalization while sharing the canonical C Data
// transport (including nested validity counts) with all other batch egress.
inline void exportWriteArrowCData(const facebook::velox::RowVectorPtr& batch,
    facebook::velox::memory::MemoryPool* pool, columnar::ArrowCData& output) {
  velox::exportCanonicalArrowCData(prepareWriteArrowExport(batch), pool, output);
}

}  // namespace pangrova::write
