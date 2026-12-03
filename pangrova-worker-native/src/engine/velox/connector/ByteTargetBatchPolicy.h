#pragma once

#include <algorithm>
#include <cstdint>

namespace pangrova::velox {

// Row count is a heuristic, not a reservation. Keep the configured byte target
// and observed row width authoritative for this heuristic; never let latency
// override memory backpressure or increase above the estimated byte target.
class ByteTargetBatchPolicy final {
 public:
  static constexpr int64_t kMinimumRows = 1;
  static constexpr int64_t kMaximumRows = 8192;
  static constexpr int64_t kDefaultTargetBytes = 4L * 1024 * 1024;

  int64_t configure(int64_t estimatedRowWidth, int64_t targetBytes) {
    target_bytes_ = targetBytes > 0 ? targetBytes : kDefaultTargetBytes;
    observed_width_ = 0;
    optimal_rows_ = rowsForWidth(std::max<int64_t>(estimatedRowWidth, 1));
    current_rows_ = optimal_rows_;
    low_pressure_ = false;
    return current_rows_;
  }

  void beginSplit() {
    // Keep the prior conservative batch count until the next actual sample.
    observed_width_ = 0;
  }

  void observe(int64_t flatBytes, int64_t rows) {
    if (flatBytes <= 0 || rows <= 0) return;
    // Round up; a positive sub-byte average must not divide by zero.
    const auto width = flatBytes / rows + (flatBytes % rows != 0);
    if (observed_width_ != 0 && width <= observed_width_) return;
    const auto first = observed_width_ == 0;
    observed_width_ = width;
    optimal_rows_ = rowsForWidth(width);
    current_rows_ = first && low_pressure_ ? optimal_rows_
                                         : std::min(current_rows_, optimal_rows_);
  }

  void memoryPressure(double usageRatio) {
    low_pressure_ = usageRatio >= 0 && usageRatio < 0.70;
    if (usageRatio >= 0.85) {
      current_rows_ = std::max(kMinimumRows, current_rows_ / 2);
    } else if (low_pressure_) {
      current_rows_ = std::min(optimal_rows_, current_rows_ + std::max<int64_t>(1, current_rows_ / 4));
    }
  }

  void ioLatency(int64_t latencyMillis) {
    // Recover more quickly only when a real low-pressure sample permits it.
    // Remote latency is never a reason to exceed the configured byte target.
    if (low_pressure_ && latencyMillis >= 50) {
      current_rows_ = std::min(optimal_rows_, current_rows_ * 2);
    }
  }

  int64_t currentRows() const { return current_rows_; }
  int64_t optimalRows() const { return optimal_rows_; }

 private:
  int64_t rowsForWidth(int64_t width) const {
    return std::clamp(target_bytes_ / width, kMinimumRows, kMaximumRows);
  }

  int64_t target_bytes_ = kDefaultTargetBytes;
  int64_t observed_width_ = 0;
  int64_t optimal_rows_ = kMinimumRows;
  int64_t current_rows_ = kMinimumRows;
  bool low_pressure_ = false;
};

}  // namespace pangrova::velox
