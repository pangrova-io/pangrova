#pragma once

#include <algorithm>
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

#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/resource/ScopedObjectVersionReader.h"
#include "engine/resource/ScopedTaskReadDeadline.h"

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
      Deadline until) {
    if (offset > originalSize || destination.size() > kExactReadRangeBytes
        || destination.size() > originalSize - offset) {
      return RangeStatus::INVALID_RANGE;
    }
    const auto taskUntil = taskDeadline.callDeadline();
    if (!taskUntil) return RangeStatus::DEADLINE;
    auto reservation = admit(destination.size(), std::min(until, *taskUntil));
    const auto currentStatus = [&] {
      const auto status = reservation.status();
      if (status != RangeStatus::OK) return status;
      return taskDeadline.callDeadline() ? RangeStatus::OK : RangeStatus::DEADLINE;
    };
    auto status = currentStatus();
    if (status != RangeStatus::OK || destination.empty()) return status;
    ScopedRangeReadContext context;
    context.deadline = reservation.deadline();
    context.stopped = [&] { return currentStatus() != RangeStatus::OK; };
    context.beforeCall = [&] {
      const auto current = currentStatus();
      if (current != RangeStatus::OK) throw ScopedRangeReadError(current);
      reservation.startCall();
    };
    try {
      reader.readRange(offset, destination.size(), reinterpret_cast<char*>(destination.data()), context);
      // Count the genuine completed backend bytes before releasing this drain owner.
      reservation.completeCall(destination.size());
      status = currentStatus();
      if (status != RangeStatus::OK) std::fill(destination.begin(), destination.end(), uint8_t{0});
      return status;
    } catch (const ScopedRangeReadError& failure) {
      status = currentStatus();
      return status == RangeStatus::OK ? failure.status() : status;
    }
  }

  // A private composite read checks this before consuming bytes or reporting
  // success. This is only a checkpoint; reservations still admit each I/O.
  void requireReadActive(const ScopedTaskReadDeadline& taskDeadline, Deadline until) const {
    if (revoked_.load() || budget_->stopped()) throw ScopedRangeReadError(RangeStatus::REVOKED);
    if (Clock::now() >= std::min(until, expires_) || !taskDeadline.callDeadline()) {
      throw ScopedRangeReadError(RangeStatus::DEADLINE);
    }
  }

  // One explicit metadata-only observation through the original scoped
  // reader. It shares the task/credential drain fences and call limit with
  // range reads; neither the object size nor HEAD headers charge payload.
  // Re-admission must name the task's already anchored original deadline.
  ObservedObjectStat statExact(const ScopedObjectVersionReader& reader, std::string_view expectedVersion,
      uint64_t expectedSize, uint64_t deadlineEpochMs, Deadline until) {
    if (expectedVersion.empty() || expectedVersion.size() > 1024 || expectedVersion == "null" ||
        std::any_of(expectedVersion.begin(), expectedVersion.end(), [](unsigned char c) {
          return c <= 32 || c == 127;
        })) {
      throw std::invalid_argument("Exact object stat requires the original provider version");
    }
    const auto task = budget_->requireExactReadDeadline(deadlineEpochMs);
    const auto taskUntil = task ? task->callDeadline() : std::nullopt;
    if (!taskUntil) throw ScopedRangeReadError(RangeStatus::DEADLINE);
    auto reservation = reserve(0, std::min(until, *taskUntil), TaskObjectReadBudget::Operation::METADATA);
    const auto currentStatus = [&] {
      const auto status = reservation.status();
      if (status != RangeStatus::OK) return status;
      return task->callDeadline() ? RangeStatus::OK : RangeStatus::DEADLINE;
    };
    const auto checkpoint = [&] {
      const auto status = currentStatus();
      if (status != RangeStatus::OK) throw ScopedRangeReadError(status);
    };
    checkpoint();
    bool started = false;
    ScopedRangeReadContext context;
    context.deadline = reservation.deadline();
    context.stopped = [&] { return currentStatus() != RangeStatus::OK; };
    context.beforeCall = [&] {
      checkpoint();
      reservation.startCall();
      started = true;
    };
    try {
      auto observed = reader.statExact(context);
      if (!started || observed.version != expectedVersion || observed.size != expectedSize ||
          (observed.etag && !validEtag(*observed.etag))) {
        throw ScopedRangeReadError(RangeStatus::RESPONSE);
      }
      // Record the genuine joined positive response before a late owner stop
      // can suppress the returned metadata. No payload bytes were consumed.
      reservation.completeCall(0);
      checkpoint();
      return observed;
    } catch (const ScopedRangeReadError&) {
      checkpoint();
      throw;
    }
  }

  // Establish a provider-local reader under the *same* credential and task
  // drain owner as its range reads. The factory may construct local signing
  // state but must not perform I/O. An unsuccessful opening destroys any
  // newly created reader before releasing the reservation.
  using ReaderFactory = std::function<std::unique_ptr<ScopedObjectVersionReader>()>;
  std::unique_ptr<ScopedObjectVersionReader> openReader(Deadline until, const ReaderFactory& factory) {
    if (!factory) throw std::invalid_argument("Missing exact object reader factory");
    auto opening = reserve(0, until, TaskObjectReadBudget::Operation::METADATA);
    requireActive(opening);
    auto reader = factory();
    requireActive(opening);
    if (!reader) throw std::invalid_argument("Exact object reader unavailable");
    return reader;
  }

  // A caller cancelling its original task notifies that existing task owner.
  // Individual reader close still releases only the reader.
  void requestTaskCancel() const { budget_->requestCancel(); }

  void revokeAndDrain() {
    std::unique_lock lock(mutex_);
    revoked_ = true;
    drained_.wait(lock, [this] { return active_calls_ == 0; });
  }

 private:
  static bool validEtag(std::string_view etag) {
    return !etag.empty() && etag.size() <= 4096 && etag != "*" &&
        std::none_of(etag.begin(), etag.end(), [](unsigned char c) { return c < 32 || c == 127; });
  }
  static void requireActive(const Reservation& reservation) {
    const auto status = reservation.status();
    if (status != RangeStatus::OK) throw ScopedRangeReadError(status);
  }
  Reservation reserve(uint64_t bytes, Deadline until, TaskObjectReadBudget::Operation operation) {
    auto owner = shared_from_this();
    std::lock_guard lock(mutex_);
    until = std::min(until, expires_);
    if (revoked_ || budget_->stopped()) return Reservation(RangeStatus::REVOKED);
    if (Clock::now() >= until) return Reservation(RangeStatus::DEADLINE);
    if (bytes > max_bytes_) return Reservation(RangeStatus::INVALID_RANGE);
    if (active_calls_ == max_calls_ || bytes > max_bytes_ - active_bytes_)
      return Reservation(RangeStatus::BUSY);
    try {
      auto attempt = budget_->begin(bytes, operation);
      ++active_calls_;
      active_bytes_ += bytes;
      return Reservation(std::move(owner), bytes, until, std::move(attempt));
    } catch (const ObjectReadRejected& refusal) {
      return Reservation(refusal.reason() == ObjectReadRejected::Reason::CANCELLED
                             ? RangeStatus::REVOKED
                             : RangeStatus::BUDGET_EXHAUSTED);
    }
  }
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
