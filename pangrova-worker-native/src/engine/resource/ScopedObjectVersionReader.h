#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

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
  TRANSPORT,
  UNSUPPORTED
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

// Actual metadata returned by a successful exact provider HEAD. The reader
// already owns the original scoped object key, so there is no caller-supplied
// location here. A provider must explicitly supply its observed modification
// time; absent ETag is represented as absent, never inferred from the receipt.
struct ObservedObjectStat final {
  ObservedObjectStat(std::string actualVersion, uint64_t actualSize,
      std::chrono::sys_seconds actualLastModified, std::optional<std::string> actualEtag)
      : version(std::move(actualVersion)), size(actualSize), lastModified(actualLastModified),
        etag(std::move(actualEtag)) {}
  const std::string version;
  const uint64_t size;
  const std::chrono::sys_seconds lastModified;
  const std::optional<std::string> etag;
};

// One immutable, provider-qualified object. Each operation is synchronous,
// owns no destination memory, and performs at most one bounded provider call.
// Destination bytes are invalid on failure. No latest lookup or retry.
class ScopedObjectVersionReader {
 public:
  virtual ~ScopedObjectVersionReader() = default;
  ScopedObjectVersionReader(const ScopedObjectVersionReader&) = delete;
  ScopedObjectVersionReader& operator=(const ScopedObjectVersionReader&) = delete;
  virtual void readRange(uint64_t offset, uint64_t count, char* destination,
      const ScopedRangeReadContext& context = {}) const = 0;
  // Metadata is a separate positive observation, not an empty range or a
  // cached receipt. Providers without a qualified HEAD explicitly deny it.
  virtual ObservedObjectStat statExact(const ScopedRangeReadContext& = {}) const {
    throw ScopedRangeReadError(RangeStatus::UNSUPPORTED);
  }

 protected:
  ScopedObjectVersionReader() = default;
};

}  // namespace pangrova::resource
