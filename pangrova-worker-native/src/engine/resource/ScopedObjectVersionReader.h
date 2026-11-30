#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <stdexcept>

namespace pangrova::resource {

enum class RangeStatus {
  OK,
  INVALID_RANGE,
  BUSY,
  BUDGET_EXHAUSTED,
  REVOKED,
  DEADLINE,
  SIGNING,
  AUTHORIZATION,
  RESPONSE,
  TRANSPORT
};

// Redacted provider-neutral failure, never a signed URL or SDK diagnostic.
class ScopedRangeReadError final : public std::runtime_error {
 public:
  explicit ScopedRangeReadError(RangeStatus status)
      : std::runtime_error("Exact scoped object range is unconfirmed"), status_(status) {}
  RangeStatus status() const noexcept { return status_; }

 private:
  const RangeStatus status_;
};

struct ScopedRangeReadContext {
  using Clock = std::chrono::steady_clock;
  std::function<bool()> stopped;
  Clock::time_point deadline = Clock::time_point::max();
  // Called immediately before the joined backend operation. Admission and
  // cumulative accounting remain with the caller, never with this provider.
  std::function<void()> beforeCall;
};

// One immutable, provider-qualified object. Each operation is synchronous,
// owns no destination memory, and performs at most one bounded provider GET.
// Destination bytes are invalid on failure. No latest lookup or retry.
class ScopedObjectVersionReader {
 public:
  virtual ~ScopedObjectVersionReader() = default;
  ScopedObjectVersionReader(const ScopedObjectVersionReader&) = delete;
  ScopedObjectVersionReader& operator=(const ScopedObjectVersionReader&) = delete;
  virtual void readRange(uint64_t offset, uint64_t count, char* destination,
      const ScopedRangeReadContext& context = {}) const = 0;

 protected:
  ScopedObjectVersionReader() = default;
};

}  // namespace pangrova::resource
