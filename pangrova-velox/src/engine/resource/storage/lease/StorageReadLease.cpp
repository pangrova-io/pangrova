#include "engine/resource/storage/lease/StorageReadLease.h"

#include <algorithm>

#include "engine/resource/ExactRangePlan.h"

namespace pangrova::resource {
namespace {

bool validEtag(std::string_view etag) {
  return !etag.empty() && etag.size() <= 4096 && etag != "*" &&
      std::none_of(etag.begin(), etag.end(), [](unsigned char c) { return c < 32 || c == 127; });
}

void requireActive(const StorageReadLease::Reservation& reservation) {
  const auto status = reservation.status();
  if (status != RangeStatus::OK) throw ScopedRangeReadError(status);
}

}  // namespace

StorageReadLease::Reservation StorageReadLease::reserve(
    uint64_t bytes, Deadline until, TaskObjectReadBudget::Operation operation) {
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

RangeStatus StorageReadLease::readOriginalRange(const ScopedObjectVersionReader& reader,
    uint64_t originalSize, const ScopedTaskReadDeadline& taskDeadline, uint64_t offset,
    std::span<uint8_t> destination, Deadline until) {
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

void StorageReadLease::requireReadActive(const ScopedTaskReadDeadline& taskDeadline, Deadline until) const {
  if (revoked_.load() || budget_->stopped()) throw ScopedRangeReadError(RangeStatus::REVOKED);
  if (Clock::now() >= std::min(until, expires_) || !taskDeadline.callDeadline()) {
    throw ScopedRangeReadError(RangeStatus::DEADLINE);
  }
}

ObservedObjectStat StorageReadLease::statExact(const ScopedObjectVersionReader& reader,
    std::string_view expectedVersion, uint64_t expectedSize, uint64_t deadlineEpochMs, Deadline until) {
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

std::unique_ptr<ScopedObjectVersionReader> StorageReadLease::openReader(
    Deadline until, const ReaderFactory& factory) {
  if (!factory) throw std::invalid_argument("Missing exact object reader factory");
  auto opening = reserve(0, until, TaskObjectReadBudget::Operation::METADATA);
  requireActive(opening);
  auto reader = factory();
  requireActive(opening);
  if (!reader) throw std::invalid_argument("Exact object reader unavailable");
  return reader;
}

void StorageReadLease::revokeAndDrain() {
  std::unique_lock lock(mutex_);
  revoked_ = true;
  drained_.wait(lock, [this] { return active_calls_ == 0; });
}

}  // namespace pangrova::resource
