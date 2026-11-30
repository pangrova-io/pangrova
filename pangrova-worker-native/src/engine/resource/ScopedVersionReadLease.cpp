#include "engine/resource/ScopedVersionReadLease.h"

#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/WorkerStorageAuthority.h"
#include "engine/split/ExactSourceIdentity.h"

#include <algorithm>
#include <stdexcept>

namespace pangrova::resource {

ScopedVersionReadLease ScopedVersionReadLease::open(const protocol::v2::TaskRequest& task,
    size_t splitIndex, std::shared_ptr<StorageReadLease> lease, const Factory& factory) {
  if (!lease || !factory || !task.deadline_epoch_ms() || task.security().tenant_id().empty()
      || splitIndex >= static_cast<size_t>(task.splits_size())) {
    throw std::invalid_argument("Exact source reader requires an admitted task and lease");
  }
  const auto& split = task.splits(static_cast<int>(splitIndex));
  const auto source = pangrova::split::requireExactSourceIdentity(split);
  const auto& tenant = task.security().tenant_id();
  const auto& storage = selectWorkerLocalStorageAuthority(task.worker_local_storage_bindings(),
      split.catalog(), tenant);
  // Provider factory separately verifies its actual transport and original route.
  auto reader = factory(split, storage, tenant);
  if (!reader) throw std::invalid_argument("Exact source storage reader unavailable");
  return ScopedVersionReadLease(std::move(reader), std::move(lease), source.size, task.deadline_epoch_ms());
}

ScopedVersionReadLease::ScopedVersionReadLease(std::unique_ptr<ScopedObjectVersionReader> reader,
    std::shared_ptr<StorageReadLease> lease, uint64_t size, uint64_t deadlineEpochMs)
    : reader_(std::move(reader)), lease_(std::move(lease)), size_(size), deadlineEpochMs_(deadlineEpochMs) {}

RangeStatus ScopedVersionReadLease::readAt(uint64_t offset, std::span<uint8_t> destination,
    StorageReadLease::Deadline until) const {
  if (offset > size_ || destination.size() > kExactReadRangeBytes || destination.size() > size_ - offset) {
    return RangeStatus::INVALID_RANGE;
  }
  const auto epochMs = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count();
  if (epochMs < 0 || static_cast<uint64_t>(epochMs) >= deadlineEpochMs_) return RangeStatus::DEADLINE;
  const auto remaining = std::chrono::milliseconds(
      std::min<uint64_t>(60000, deadlineEpochMs_ - static_cast<uint64_t>(epochMs)));
  auto reservation = lease_->admit(destination.size(),
      std::min(until, StorageReadLease::Clock::now() + remaining));
  auto status = reservation.status();
  if (status != RangeStatus::OK || destination.empty()) return status;
  ScopedRangeReadContext context;
  context.deadline = reservation.deadline();
  context.stopped = [&] { return reservation.status() != RangeStatus::OK; };
  context.beforeCall = [&] { reservation.startCall(); };
  try {
    reader_->readRange(offset, destination.size(), reinterpret_cast<char*>(destination.data()), context);
    // Count the genuine completed backend bytes before releasing this drain owner.
    reservation.completeCall(destination.size());
    status = reservation.status();
    if (status != RangeStatus::OK) std::fill(destination.begin(), destination.end(), uint8_t{0});
    return status;
  } catch (const ScopedRangeReadError& failure) {
    status = reservation.status();
    return status == RangeStatus::OK ? failure.status() : status;
  }
}

}  // namespace pangrova::resource
