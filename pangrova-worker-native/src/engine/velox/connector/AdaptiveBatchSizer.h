// AdaptiveBatchSizer: Adaptive batch size tuning for data sources.
// Computes optimal row count based on output schema column widths and a
// configurable target byte budget. Adjusts dynamically under memory pressure
// (halve) and recovers gradually (25% increase) when pressure is relieved.
//
// Thread-safety: NOT thread-safe. Intended for single-threaded use within
// one PangrovaVeloxDataSource instance.
//
// Placement: velox/ — Velox integration utilities.
// Validates: Requirements R18.1, R18.2, R18.3, R18.4, R18.5
#pragma once

#include <cstdint>

#include "engine/velox/connector/ByteTargetBatchPolicy.h"
#include "velox/type/Type.h"

namespace pangrova::velox {

inline constexpr int64_t kMinBatchRows = ByteTargetBatchPolicy::kMinimumRows;
inline constexpr int64_t kMaxBatchRows = ByteTargetBatchPolicy::kMaximumRows;
inline constexpr int64_t kDefaultBatchTargetBytes = ByteTargetBatchPolicy::kDefaultTargetBytes;

// Memory pressure hysteresis thresholds to prevent batch size oscillation.
// Batch size halves when usage rises above kPressureHighWatermark and
// recovers (25% increase) only when usage drops below kPressureLowWatermark.
inline constexpr double kPressureHighWatermark = 0.85;
inline constexpr double kPressureLowWatermark = 0.70;

// IO latency can accelerate recovery only within the byte-target row limit
// and after a low-memory-pressure sample.
inline constexpr int64_t kHighLatencyThresholdMs = 50;
inline constexpr double kLatencyScaleFactor = 2.0;
inline constexpr int64_t kLowLatencyThresholdMs = 5;

// Stateful batch sizer that tracks current batch size and adapts to
// memory pressure signals.
class AdaptiveBatchSizer {
 public:
  AdaptiveBatchSizer() = default;

  int64_t computeOptimalBatchSize(
      const facebook::velox::RowTypePtr& output_type,
      int64_t target_bytes = kDefaultBatchTargetBytes);

  // Adjust batch size based on memory usage ratio with hysteresis.
  // Halves batch size when usage exceeds kPressureHighWatermark (0.85).
  // Recovers (+25%) only when usage drops below kPressureLowWatermark (0.70).
  // The dead zone between 0.70–0.85 prevents oscillation.
  void adjustForMemoryPressure(double usage_ratio);

  // L2-7: Adjust batch size based on IO latency.
  // High latency can accelerate recovery toward the byte-target limit only
  // if memory pressure permits it.
  void adjustForIOLatency(int64_t latency_ms);

  // Calibrate against observed row widths, retaining the widest observed
  // average for this split and the original configured target bytes.
  void calibrate(int64_t actual_flat_bytes, int64_t row_count);

  void beginSplit() { policy_.beginSplit(); }

  int64_t getCurrentBatchSize() const { return policy_.currentRows(); }
  int64_t getOptimalBatchSize() const { return policy_.optimalRows(); }

  static int64_t estimateRowWidth(const facebook::velox::RowTypePtr& row_type);

 private:
  ByteTargetBatchPolicy policy_;
};

}  // namespace pangrova::velox
