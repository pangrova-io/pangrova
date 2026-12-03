#pragma once

#include <atomic>
#include <cstdint>
#include <exception>
#include <limits>
#include <memory>
#include <utility>

#include <folly/ScopeGuard.h>

#include "engine/velox/plan/OperatorMemoryResource.h"
#include "velox/common/base/Exceptions.h"

namespace pangrova::velox {

// All merge operators in the same task draw from this live-byte limit.
class RetrievalCandidateGrant final {
 public:
  explicit RetrievalCandidateGrant(uint64_t limit) : limit_(limit) {}

  void acquire(uint64_t bytes) {
    auto used = used_.load(std::memory_order_relaxed);
    do {
      VELOX_USER_CHECK_LE(bytes, limit_ - used, "RetrievalMerge task candidate byte limit exceeded");
    } while (!used_.compare_exchange_weak(used, used + bytes, std::memory_order_relaxed));
    const auto current = used + bytes;
    auto previous = peak_.load(std::memory_order_relaxed);
    while (previous < current && !peak_.compare_exchange_weak(previous, current, std::memory_order_relaxed)) {}
  }

  void release(uint64_t bytes) noexcept {
    if (used_.fetch_sub(bytes, std::memory_order_relaxed) < bytes) std::terminate();
  }

  uint64_t peakBytes() const noexcept { return peak_.load(std::memory_order_relaxed); }
  uint64_t usedBytes() const noexcept { return used_.load(std::memory_order_relaxed); }

 private:
  const uint64_t limit_;
  std::atomic<uint64_t> used_{0};
  std::atomic<uint64_t> peak_{0};
};

// A single-driver merge retains upstream vectors and allocates its own storage
// in a Velox leaf pool. Both consume the operator and task candidate grants.
class RetrievalCandidateMemory final : public resource::OwnerMemoryResource {
 public:
  RetrievalCandidateMemory(facebook::velox::memory::MemoryPool* pool, uint64_t limit,
                           std::shared_ptr<RetrievalCandidateGrant> task)
      : owner_(pool), alignment_(pool->alignment()), limit_(limit), task_(std::move(task)) {}

  void acquire(uint64_t bytes) {
    VELOX_USER_CHECK_LE(bytes, limit_ - used_, "RetrievalMerge candidate byte limit exceeded");
    if (task_) task_->acquire(bytes);
    used_ += bytes;
  }

  void release(uint64_t bytes) noexcept {
    if (bytes > used_) std::terminate();
    used_ -= bytes;
    if (task_) task_->release(bytes);
  }

 private:
  uint64_t poolBytes(size_t bytes) const {
    if (bytes > std::numeric_limits<int64_t>::max() - (alignment_ - 1)) throw std::bad_alloc();
    return (bytes + alignment_ - 1) & ~(alignment_ - 1);
  }

  void* do_allocate(size_t bytes, size_t alignment) override {
    const auto rounded = poolBytes(bytes);
    acquire(rounded);
    auto rollback = folly::makeGuard([&] { release(rounded); });
    auto* result = owner_.allocate(bytes, alignment);
    rollback.dismiss();
    return result;
  }

  void do_deallocate(void* ptr, size_t bytes, size_t alignment) override {
    owner_.deallocate(ptr, bytes, alignment);
    release(poolBytes(bytes));
  }

  bool do_is_equal(const resource::OwnerMemoryResource& other) const noexcept override {
    return this == &other;
  }

  OperatorMemoryResource owner_;
  const uint64_t alignment_;
  const uint64_t limit_;
  const std::shared_ptr<RetrievalCandidateGrant> task_;
  uint64_t used_{0};
};

}  // namespace pangrova::velox
