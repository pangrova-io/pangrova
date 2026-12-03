// AdaptiveBatchSizer: Adaptive batch size computation and memory-pressure tuning.
// Validates: Requirements R18.1, R18.2, R18.3, R18.4, R18.5

#include "engine/velox/connector/AdaptiveBatchSizer.h"

#include <algorithm>

namespace pangrova::velox {

namespace {

int64_t estimateTypeWidth(const facebook::velox::TypePtr& type) {
  switch (type->kind()) {
    case facebook::velox::TypeKind::BOOLEAN:
      return 1;
    case facebook::velox::TypeKind::TINYINT:
      return 1;
    case facebook::velox::TypeKind::SMALLINT:
      return 2;
    case facebook::velox::TypeKind::INTEGER:
    case facebook::velox::TypeKind::REAL:
      return 4;
    case facebook::velox::TypeKind::BIGINT:
    case facebook::velox::TypeKind::DOUBLE:
    case facebook::velox::TypeKind::TIMESTAMP:
      return 8;
    case facebook::velox::TypeKind::VARCHAR:
    case facebook::velox::TypeKind::VARBINARY:
      return 32;
    default:
      return 64;
  }
}

}  // namespace

int64_t AdaptiveBatchSizer::estimateRowWidth(
    const facebook::velox::RowTypePtr& row_type) {
  if (!row_type || row_type->size() == 0) {
    return 1;
  }
  int64_t total = 0;
  for (size_t i = 0; i < row_type->size(); ++i) {
    total += estimateTypeWidth(row_type->childAt(i));
  }
  return std::max(total, int64_t{1});
}

int64_t AdaptiveBatchSizer::computeOptimalBatchSize(
    const facebook::velox::RowTypePtr& output_type,
    int64_t target_bytes) {
  return policy_.configure(estimateRowWidth(output_type), target_bytes);
}

void AdaptiveBatchSizer::adjustForMemoryPressure(double usage_ratio) {
  policy_.memoryPressure(usage_ratio);
}

void AdaptiveBatchSizer::calibrate(int64_t actual_flat_bytes, int64_t row_count) {
  policy_.observe(actual_flat_bytes, row_count);
}

void AdaptiveBatchSizer::adjustForIOLatency(int64_t latency_ms) {
  policy_.ioLatency(latency_ms);
}

}  // namespace pangrova::velox
