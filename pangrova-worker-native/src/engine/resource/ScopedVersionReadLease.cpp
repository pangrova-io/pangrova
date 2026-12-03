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
  auto deadline = lease->exactReadDeadline(task.deadline_epoch_ms());
  if (!deadline) throw ScopedRangeReadError(RangeStatus::DEADLINE);
  const auto until = deadline->callDeadline();
  if (!until) throw ScopedRangeReadError(RangeStatus::DEADLINE);
  // Provider factory separately verifies its actual transport and original
  // route. The local factory must not outlive either task or credential drain.
  auto reader = lease->openReader(*until, [&] {
    if (!deadline->callDeadline()) throw ScopedRangeReadError(RangeStatus::DEADLINE);
    auto opened = factory(split, storage, tenant);
    // Destroy an expired local reader inside the same active opening fence.
    if (!deadline->callDeadline()) throw ScopedRangeReadError(RangeStatus::DEADLINE);
    return opened;
  });
  return ScopedVersionReadLease(std::move(reader), std::move(lease), source.size, source.provider_version,
      task.deadline_epoch_ms(), std::move(deadline));
}

ScopedVersionReadLease::ScopedVersionReadLease(std::unique_ptr<ScopedObjectVersionReader> reader,
    std::shared_ptr<StorageReadLease> lease, uint64_t size, std::string version,
    uint64_t deadlineEpochMs, std::shared_ptr<const ScopedTaskReadDeadline> deadline)
    : reader_(std::move(reader)), lease_(std::move(lease)), size_(size), version_(std::move(version)),
      deadlineEpochMs_(deadlineEpochMs), deadline_(std::move(deadline)) {}

ObservedObjectStat ScopedVersionReadLease::statExact(StorageReadLease::Deadline until) const {
  return lease_->statExact(*reader_, version_, size_, deadlineEpochMs_, until);
}

RangeStatus ScopedVersionReadLease::readAt(uint64_t offset, std::span<uint8_t> destination,
    StorageReadLease::Deadline until) const {
  if (offset > size_ || destination.size() > kExactReadRangeBytes || destination.size() > size_ - offset) {
    return RangeStatus::INVALID_RANGE;
  }
  const auto taskUntil = deadline_->callDeadline();
  if (!taskUntil) return RangeStatus::DEADLINE;
  auto reservation = lease_->admit(destination.size(), std::min(until, *taskUntil));
  const auto currentStatus = [&] {
    const auto status = reservation.status();
    if (status != RangeStatus::OK) return status;
    return deadline_->callDeadline() ? RangeStatus::OK : RangeStatus::DEADLINE;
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
    reader_->readRange(offset, destination.size(), reinterpret_cast<char*>(destination.data()), context);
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

}  // namespace pangrova::resource
