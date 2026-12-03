#pragma once

#include "engine/executor/queue/BoundedQueue.h"
#include "velox/vector/ComplexVector.h"

namespace pangrova::executor {

// Result batch queue — stores RowVectorPtr directly.
// Java pulls via nativeGetNextBatch using C Data Interface
// (ColumnarDataExporter::exportBatchToJava), avoiding RecordBatch intermediary.
using OutputQueue = BoundedQueue<facebook::velox::RowVectorPtr>;

}  // namespace pangrova::executor
