#pragma once
#include <array>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <stdexcept>

namespace pangrova::temporal::detail {
/** The preferred batch target is soft for one already admitted row only. */
inline bool temporalBatchWouldExceed(uint64_t used, uint64_t charge, uint64_t target, bool hasRows) {
  return hasRows && (used >= target || charge > target - used);
}

/** Stage-global V1 admission. Keep original physical and correlation byte accounting.
 * A single bridge owns an instance per Task/split-group, not per pipeline.
 * Callers must stop on any rejected admission and must not publish before ready(). */
class TemporalInputBudget {
 public:
  enum class Side : size_t { kReference, kObservation };
  TemporalInputBudget(uint64_t maxRows,uint64_t maxBytes)
      : maxRows_(maxRows),maxBytes_(maxBytes) {
    if (!maxRows || !maxBytes) throw std::invalid_argument("TemporalMatch requires bounded input");
  }
  void admit(Side side,uint64_t rows,uint64_t physicalBytes) {
    std::scoped_lock lock(mutex_);
    if (ended_.at(static_cast<size_t>(side))) throw std::invalid_argument("TemporalMatch input already ended");
    if (rows>maxRows_-rows_) throw std::invalid_argument("TemporalMatch input row limit exceeded");
    if (physicalBytes>maxBytes_-bytes_) throw std::invalid_argument("TemporalMatch input byte limit exceeded");
    const auto remaining=maxBytes_-bytes_-physicalBytes;
    if (rows>remaining/256) throw std::invalid_argument("TemporalMatch correlation byte limit exceeded");
    rows_+=rows; bytes_+=physicalBytes+rows*256;
  }
  void end(Side side) {
    std::scoped_lock lock(mutex_);
    ended_.at(static_cast<size_t>(side))=true;
  }
  bool ready() const {
    std::scoped_lock lock(mutex_);
    return ended_[0]&&ended_[1];
  }
 private:
  uint64_t maxRows_,maxBytes_,rows_{0},bytes_{0};
  mutable std::mutex mutex_;
  std::array<bool,2> ended_{};
};
}
