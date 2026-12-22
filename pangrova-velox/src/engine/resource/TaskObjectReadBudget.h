#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>

namespace facebook::velox {
class IoStats;
}

namespace pangrova::resource {

class ScopedTaskReadDeadline;

// Atomic grant admission reports a typed refusal without a check-then-charge race.
class ObjectReadRejected final : public std::runtime_error {
 public:
  enum class Reason { CANCELLED, EXHAUSTED };
  explicit ObjectReadRejected(Reason reason)
      : std::runtime_error(reason == Reason::CANCELLED ? "Task object read cancelled or released"
                                                       : "Task object-store requested-read grant exhausted"),
        reason_(reason) {}
  Reason reason() const noexcept { return reason_; }

 private:
  const Reason reason_;
};

/** One admitted task grant. Counts backend requested ranges, including failed attempts. */
class TaskObjectReadBudget final : public std::enable_shared_from_this<TaskObjectReadBudget> {
 public:
  enum class Operation { PAYLOAD, METADATA };
  struct Counters {
    uint64_t requested_bytes = 0;
    uint64_t returned_bytes = 0;
    uint64_t payload_calls = 0;
    uint64_t metadata_calls = 0;
    uint64_t failed_calls = 0;
    uint64_t s3_sdk_attempts = 0;
    uint64_t s3_sdk_retries = 0;
    uint64_t s3_response_body_bytes = 0;
    uint64_t parquet_range_hit_bytes = 0;
    uint64_t parquet_range_fill_bytes = 0;
    uint64_t cache_hit_bytes = 0;
    uint64_t cache_miss_bytes = 0;
    uint64_t cache_hits = 0;
    uint64_t cache_misses = 0;
    uint64_t cache_evictions = 0;
    uint64_t cache_rejections = 0;
  };

  // Each owner issues calls serially and publishes their outcomes when its
  // operation exits, under the same lock that releases the drain fence.
  class Attempt final {
   public:
    ~Attempt();
    Attempt(Attempt&&) noexcept = default;
    Attempt(const Attempt&) = delete;
    Attempt& operator=(const Attempt&) = delete;
    // Linearizes actual backend starts against task cancellation. Calls within
    // an admitted multi-range operation remain serial; a started call may
    // still complete and publish its real byte count after cancellation.
    void startCall();
    void completeCall(uint64_t bytes);
    // Only the materialization owner publishes a lookup. Range attempts inside
    // that lookup remain independent physical I/O and never count as misses.
    void artifactServed(uint64_t bytes, bool downloaded) noexcept {
      lookup_ = downloaded ? Lookup::MISS : Lookup::HIT;
      artifact_bytes_ = bytes;
    }
    // Publish only ranges fully copied and admitted under this attempt.
    void parquetRangeServed(uint64_t bytes, bool filled) noexcept {
      (filled ? range_fill_bytes_ : range_hit_bytes_) += bytes;
    }
    void artifactEvicted() noexcept { ++evictions_; }
    void artifactRejected() noexcept { lookup_ = Lookup::REJECTED; }
    // One whole-file prospective allowance, consumed exactly once by its
    // already admitted read owner after the original write completes.
    void requireUnusedPayloadReservation(const TaskObjectReadBudget& owner, uint64_t bytes) const;

   private:
    friend class TaskObjectReadBudget;
    Attempt(std::shared_ptr<TaskObjectReadBudget> owner, uint64_t bytes, Operation operation,
        bool started) noexcept;
    std::shared_ptr<TaskObjectReadBudget> owner_;
    uint64_t reserved_bytes_;
    Operation operation_;
    uint64_t calls_ = 0;
    uint64_t completed_calls_ = 0;
    uint64_t returned_bytes_ = 0;
    enum class Lookup { NONE, HIT, MISS, REJECTED };
    Lookup lookup_ = Lookup::NONE;
    uint64_t range_hit_bytes_ = 0;
    uint64_t range_fill_bytes_ = 0;
    uint64_t artifact_bytes_ = 0;
    uint64_t evictions_ = 0;
  };
  explicit TaskObjectReadBudget(uint64_t limit, std::string tenant_id = {});
  // Captured once from the admitted task, independent of rotating storage credentials.
  const std::string& tenantId() const noexcept { return tenant_id_; }
  ~TaskObjectReadBudget();
  facebook::velox::IoStats* s3IoStats();
  // One exact task deadline shared across readers, splits and credential rotations.
  // The first expired admission stays absent; a different epoch is not a new grant.
  std::shared_ptr<const ScopedTaskReadDeadline> exactReadDeadline(uint64_t deadlineEpochMs);
  // Operations after reader open may only redeem the already anchored epoch.
  std::shared_ptr<const ScopedTaskReadDeadline> requireExactReadDeadline(uint64_t deadlineEpochMs) const;
  Attempt begin(uint64_t requested_bytes, Operation operation = Operation::PAYLOAD) {
    return beginAttempt(requested_bytes, operation, false);
  }
  // For an immediately following backend call only: reserve and linearize
  // its start at once. Operations with preparation or multiple ranges must
  // retain begin() and the separate startCall() checkpoints.
  Attempt beginCall(uint64_t requested_bytes, Operation operation = Operation::PAYLOAD) {
    return beginAttempt(requested_bytes, operation, true);
  }
  void requestCancel();
  bool stopped() const noexcept;
  void stopAndDrain();
  // A coherent snapshot of admitted reservations and finished adapter operations.
  Counters snapshot() const;
  // Read-only view of the existing admitted bytes, never a new reservation.
  uint64_t admittedReadBytes() const noexcept { return limit_; }
  uint64_t requestedBytes() const { return snapshot().requested_bytes; }
  uint64_t completedReturnedBytes() const { return snapshot().returned_bytes; }
  uint64_t activeReads() const;

 private:
  Attempt beginAttempt(uint64_t requested_bytes, Operation operation, bool started);
  const uint64_t limit_;
  const std::string tenant_id_;
  mutable std::mutex mutex_;
  std::condition_variable drained_;
  Counters counters_;
  // SDK-specific telemetry is an optional extension. The cumulative accounting
  // and drain fence do not depend on a Velox or provider SDK type definition.
  std::shared_ptr<facebook::velox::IoStats> s3_io_stats_;
  std::function<void(Counters&)> s3_metrics_;
  std::optional<uint64_t> exact_deadline_epoch_ms_;
  std::shared_ptr<const ScopedTaskReadDeadline> exact_read_deadline_;
  uint64_t active_ = 0;
  std::atomic_bool stopped_{false};
};

}  // namespace pangrova::resource
