#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <optional>

namespace pangrova::resource {

// One task's admitted deadline, anchored to steady time. Wall clock changes
// may narrow, never restore, the total elapsed allowance. Every individual
// backend call retains the existing 60-second maximum.
class ScopedTaskReadDeadline final {
 public:
  using Clock = std::chrono::steady_clock;
  using Deadline = Clock::time_point;

  static std::optional<ScopedTaskReadDeadline> admit(
      uint64_t deadlineEpochMs, int64_t epochMs, Deadline now) noexcept {
    if (epochMs < 0 || static_cast<uint64_t>(epochMs) >= deadlineEpochMs) return std::nullopt;
    return ScopedTaskReadDeadline(deadlineEpochMs, now, deadlineEpochMs - static_cast<uint64_t>(epochMs));
  }

  static std::optional<ScopedTaskReadDeadline> admit(uint64_t deadlineEpochMs) noexcept {
    const auto now = Clock::now();
    return admit(deadlineEpochMs, wallEpochMillis(), now);
  }

  ScopedTaskReadDeadline(const ScopedTaskReadDeadline&) = delete;
  ScopedTaskReadDeadline& operator=(const ScopedTaskReadDeadline&) = delete;
  ScopedTaskReadDeadline& operator=(ScopedTaskReadDeadline&&) = delete;
  ScopedTaskReadDeadline(ScopedTaskReadDeadline&& source) noexcept
      : deadline_epoch_ms_(source.deadline_epoch_ms_), admitted_at_(source.admitted_at_),
        limit_elapsed_ms_(source.limit_elapsed_ms_.exchange(0, std::memory_order_acq_rel)) {}

  std::optional<Deadline> callDeadline(int64_t epochMs, Deadline now) const noexcept {
    // Invalid clocks cannot restore admission. Guard the duration difference
    // before subtracting, even for a maximally distant synthetic clock.
    if (epochMs < 0 || now < admitted_at_) return expire();
    const auto start = admitted_at_.time_since_epoch();
    const auto end = now.time_since_epoch();
    if (start < Clock::duration::zero() && end > Clock::duration::max() + start) return expire();
    const auto elapsed = static_cast<uint64_t>(
        std::chrono::ceil<std::chrono::milliseconds>(end - start).count());
    const auto wall = static_cast<uint64_t>(epochMs);
    const auto wallRemaining = wall < deadline_epoch_ms_ ? deadline_epoch_ms_ - wall : uint64_t{0};
    const auto wallLimit = wallRemaining > std::numeric_limits<uint64_t>::max() - elapsed
        ? std::numeric_limits<uint64_t>::max() : elapsed + wallRemaining;
    const auto limit = narrow(wallLimit);
    if (elapsed >= limit || wallRemaining == 0) return std::nullopt;
    const auto milliseconds = std::min<uint64_t>({60000, limit - elapsed, wallRemaining});
    const auto duration = std::chrono::duration_cast<Clock::duration>(std::chrono::milliseconds(milliseconds));
    if (duration <= Clock::duration::zero() || now > Deadline::max() - duration) return expire();
    return now + duration;
  }

  std::optional<Deadline> callDeadline() const noexcept {
    const auto now = Clock::now();
    return callDeadline(wallEpochMillis(), now);
  }

 private:
  ScopedTaskReadDeadline(uint64_t deadlineEpochMs, Deadline admittedAt, uint64_t elapsedLimit) noexcept
      : deadline_epoch_ms_(deadlineEpochMs), admitted_at_(admittedAt), limit_elapsed_ms_(elapsedLimit) {}

  static int64_t wallEpochMillis() noexcept {
    const auto elapsed = std::chrono::system_clock::now().time_since_epoch();
    if (elapsed < std::chrono::system_clock::duration::zero()) return -1;
    // Rounding upward cannot extend the coordinator's millisecond deadline.
    return std::chrono::ceil<std::chrono::milliseconds>(elapsed).count();
  }

  uint64_t narrow(uint64_t candidate) const noexcept {
    auto observed = limit_elapsed_ms_.load(std::memory_order_acquire);
    while (candidate < observed && !limit_elapsed_ms_.compare_exchange_weak(
        observed, candidate, std::memory_order_acq_rel, std::memory_order_acquire)) { }
    return std::min(observed, candidate);
  }

  std::optional<Deadline> expire() const noexcept {
    (void)narrow(0);
    return std::nullopt;
  }

  const uint64_t deadline_epoch_ms_;
  const Deadline admitted_at_;
  mutable std::atomic<uint64_t> limit_elapsed_ms_;
};

}  // namespace pangrova::resource
