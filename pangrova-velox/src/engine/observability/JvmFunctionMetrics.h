#pragma once

#include <array>
#include <chrono>
#include <cstdint>
#include <stdexcept>
#include <string>

#include "velox/common/base/RuntimeMetrics.h"

namespace pangrova::observability {

// Fixed keys, indexed by the callback layout. A name, argument or model can
// never enter an operator's runtime stat keys.
struct JvmFunctionMetrics {
  using Clock = std::chrono::steady_clock;
  using Counter = facebook::velox::RuntimeCounter;
  static constexpr std::array<const char*, 3> prefixes{
      "jvmScalar", "jvmBatch", "jvmGoverned"};
  static constexpr uint64_t kBatchLimit = 64ULL << 20;
  static constexpr uint64_t kValueLimit = 16ULL << 20;

  int64_t decodeNanos = 0;
  int64_t boxNanos = 0;
  int64_t prepareNanos = 0;
  int64_t writeNanos = 0;
  uint64_t copiedBytes = 0;
  int64_t kind = -1;
  int64_t wrapNanos = 0;
  int64_t invokeNanos = 0;
  int64_t normalizeNanos = 0;
  int64_t transportNanos = 0;
  int64_t allocatedBytes = -1;

  static int64_t elapsed(Clock::time_point from) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - from).count();
  }

  void copy(uint64_t bytes) {
    if (bytes > kValueLimit || bytes > kBatchLimit - copiedBytes) {
      throw std::length_error("JVM function exceeds its value or batch transfer limit");
    }
    copiedBytes += bytes;
  }

  void publish(int64_t rows) const {
    const std::string prefix = prefixes.at(kind);
    auto stat = [&](const char* suffix, int64_t value,
                    Counter::Unit unit = Counter::Unit::kNanos) {
      facebook::velox::addThreadLocalRuntimeStat(prefix + suffix, Counter(value, unit));
    };
    stat("Batches", 1, Counter::Unit::kNone);
    stat("Rows", rows, Counter::Unit::kNone);
    stat("DecodeNanos", decodeNanos);
    stat("BoxNanos", boxNanos);
    stat("PrepareNanos", prepareNanos);
    stat("WrapNanos", wrapNanos);
    stat("InvokeNanos", invokeNanos);
    stat("NormalizeNanos", normalizeNanos);
    stat("TransportNanos", transportNanos);
    stat("WriteNanos", writeNanos);
    stat("CopiedBytes", static_cast<int64_t>(copiedBytes), Counter::Unit::kBytes);
    if (allocatedBytes >= 0) {
      stat("AllocatedBytes", allocatedBytes, Counter::Unit::kBytes);
      stat("MeasuredAllocations", 1, Counter::Unit::kNone);
    }
  }
};

} // namespace pangrova::observability
