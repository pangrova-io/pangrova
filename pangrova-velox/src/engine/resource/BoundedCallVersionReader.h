#pragma once

#include <atomic>
#include <memory>
#include <stdexcept>
#include <utility>

#include "engine/resource/ScopedObjectVersionReader.h"

namespace pangrova::resource {

// A shared ceiling for actual provider calls, including HEADs whose byte
// cost is zero. Byte accounting remains solely with the original read lease.
class BoundedCallVersionReader final : public ScopedObjectVersionReader {
 public:
  using Calls = std::shared_ptr<std::atomic_uint32_t>;

  BoundedCallVersionReader(std::unique_ptr<ScopedObjectVersionReader> source, Calls calls)
      : source_(std::move(source)), calls_(std::move(calls)) {
    if (!source_ || !calls_) throw std::invalid_argument("Exact provider needs its original call budget");
  }

  void readRange(uint64_t offset, uint64_t count, char* destination,
      const ScopedRangeReadContext& context) const override {
    source_->readRange(offset, count, destination, bounded(context));
  }

  ObservedObjectStat statExact(const ScopedRangeReadContext& context) const override {
    return source_->statExact(bounded(context));
  }

 private:
  ScopedRangeReadContext bounded(const ScopedRangeReadContext& original) const {
    auto scoped = original;
    scoped.beforeCall = [calls = calls_, before = original.beforeCall] {
      auto available = calls->load(std::memory_order_relaxed);
      while (available != 0 && !calls->compare_exchange_weak(available, available - 1,
                                  std::memory_order_relaxed, std::memory_order_relaxed)) {}
      if (available == 0) throw ScopedRangeReadError(RangeStatus::BUDGET_EXHAUSTED);
      if (before) before();
    };
    return scoped;
  }

  const std::unique_ptr<ScopedObjectVersionReader> source_;
  const Calls calls_;
};

}  // namespace pangrova::resource
