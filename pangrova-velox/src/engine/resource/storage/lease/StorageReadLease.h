#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <string_view>
#include <utility>

#include "engine/resource/ScopedObjectVersionReader.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/resource/storage/lease/ScopedTaskReadDeadline.h"

namespace pangrova::resource {

// One immutable credential generation and bounded transport grant; no work queue.
// BUSY propagates to the task scheduler. Every admitted range charges the same
// cumulative task budget as other Native I/O, while the caller owns its memory.
class StorageReadLease final : public std::enable_shared_from_this<StorageReadLease> {
 public:
  using Clock = std::chrono::steady_clock;
  using Deadline = Clock::time_point;
  StorageReadLease(std::shared_ptr<TaskObjectReadBudget> budget, Deadline expires, uint32_t max_calls,
                   uint64_t max_bytes)
      : budget_(std::move(budget)), expires_(expires), max_calls_(max_calls), max_bytes_(max_bytes) {
    if (!budget_ || !max_calls || !max_bytes) throw std::invalid_argument("Empty storage read grant");
  }
  class Reservation final {
   public:
    Reservation(Reservation&&) noexcept = default;
    Reservation(const Reservation&) = delete;
    ~Reservation() {
      if (!owner_) return;
      // Publish the finished backend outcome before releasing the lease fence.
      attempt_.reset();
      std::lock_guard lock(owner_->mutex_);
      owner_->active_bytes_ -= bytes_;
      if (--owner_->active_calls_ == 0) owner_->drained_.notify_all();
    }
    RangeStatus status() const noexcept {
      if (!owner_) return initial_;
      if (owner_->revoked_.load() || owner_->budget_->stopped()) return RangeStatus::REVOKED;
      return Clock::now() >= until_ ? RangeStatus::DEADLINE : RangeStatus::OK;
    }
    Deadline deadline() const { return until_; }
    void startCall() {
      if (!owner_) throw std::logic_error("Range lacks an active reservation");
      // Same lock order as admission: credential owner, then task owner.
      // Once this call-start wins, revoke/drain must join it, not discard
      // its genuine completion. Otherwise do not enter the backend.
      std::lock_guard lock(owner_->mutex_);
      const auto current = status();
      if (current != RangeStatus::OK) throw ScopedRangeReadError(current);
      if (started_) throw std::logic_error("Exact range already started its backend call");
      try {
        attempt_->startCall();
      } catch (const ObjectReadRejected& refusal) {
        throw ScopedRangeReadError(refusal.reason() == ObjectReadRejected::Reason::CANCELLED
                                       ? RangeStatus::REVOKED
                                       : RangeStatus::BUDGET_EXHAUSTED);
      }
      started_ = true;
    }
    void completeCall(uint64_t bytes) {
      if (!owner_) throw std::logic_error("Range lacks an active reservation");
      attempt_->completeCall(bytes);
    }

   private:
    friend class StorageReadLease;
    explicit Reservation(RangeStatus error) : initial_(error) {}
    Reservation(std::shared_ptr<StorageReadLease> owner, uint64_t bytes, Deadline until,
                TaskObjectReadBudget::Attempt attempt)
        : owner_(std::move(owner)), bytes_(bytes), until_(until), attempt_(std::move(attempt)) {}
    std::shared_ptr<StorageReadLease> owner_;
    uint64_t bytes_ = 0;
    Deadline until_{};
    RangeStatus initial_ = RangeStatus::REVOKED;
    std::optional<TaskObjectReadBudget::Attempt> attempt_;
    bool started_ = false;
  };

  std::shared_ptr<const ScopedTaskReadDeadline> exactReadDeadline(uint64_t deadlineEpochMs) const {
    return budget_->exactReadDeadline(deadlineEpochMs);
  }

  Reservation admit(uint64_t bytes, Deadline until) {
    return reserve(bytes, until, TaskObjectReadBudget::Operation::PAYLOAD);
  }

  // Both source-file and artifact owners join exactly one call against this
  // original anchored task deadline. No second outer range reservation.
  RangeStatus readOriginalRange(const ScopedObjectVersionReader& reader, uint64_t originalSize,
      const ScopedTaskReadDeadline& taskDeadline, uint64_t offset, std::span<uint8_t> destination,
      Deadline until);

  // A private composite read checks this before consuming bytes or reporting
  // success. This is only a checkpoint; reservations still admit each I/O.
  void requireReadActive(const ScopedTaskReadDeadline& taskDeadline, Deadline until) const;

  // One explicit metadata-only observation through the original scoped
  // reader. It shares the task/credential drain fences and call limit with
  // range reads; neither the object size nor HEAD headers charge payload.
  // Re-admission must name the task's already anchored original deadline.
  ObservedObjectStat statExact(const ScopedObjectVersionReader& reader, std::string_view expectedVersion,
      uint64_t expectedSize, uint64_t deadlineEpochMs, Deadline until);

  // Establish a provider-local reader under the *same* credential and task
  // drain owner as its range reads. The factory may construct local signing
  // state but must not perform I/O. An unsuccessful opening destroys any
  // newly created reader before releasing the reservation.
  using ReaderFactory = std::function<std::unique_ptr<ScopedObjectVersionReader>()>;
  std::unique_ptr<ScopedObjectVersionReader> openReader(Deadline until, const ReaderFactory& factory);

  // A caller cancelling its original task notifies that existing task owner.
  // Individual reader close still releases only the reader.
  void requestTaskCancel() const { budget_->requestCancel(); }

  void revokeAndDrain();

 private:
  Reservation reserve(uint64_t bytes, Deadline until, TaskObjectReadBudget::Operation operation);

  const std::shared_ptr<TaskObjectReadBudget> budget_;
  const Deadline expires_;
  const uint32_t max_calls_;
  const uint64_t max_bytes_;
  std::atomic_bool revoked_{false};
  std::mutex mutex_;
  std::condition_variable drained_;
  uint32_t active_calls_ = 0;
  uint64_t active_bytes_ = 0;
};
}  // namespace pangrova::resource
