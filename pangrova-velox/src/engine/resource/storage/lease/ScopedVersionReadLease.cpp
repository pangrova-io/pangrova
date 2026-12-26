#include "engine/resource/storage/lease/ScopedVersionReadLease.h"

#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/WorkerStorageAuthority.h"
#include "engine/split/ExactSourceIdentity.h"

#include <algorithm>
#include <limits>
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
  return openOriginal(source.size, source.provider_version, std::move(lease), task.deadline_epoch_ms(),
      StorageReadLease::Deadline::max(), [&] { return factory(split, storage, tenant); });
}

ScopedVersionReadLease ScopedVersionReadLease::openRetained(
    const protocol::v2::ExactObjectRevisionRef& original, std::shared_ptr<StorageReadLease> lease,
    uint64_t taskDeadlineEpochMs, StorageReadLease::Deadline until, const RetainedFactory& factory) {
  if (!factory || !validExactObjectRevisionEnvelope(original) ||
      original.size_bytes() > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
    throw std::invalid_argument("Retained object requires its original typed version");
  }
  return openOriginal(original.size_bytes(), original.version_id(), std::move(lease), taskDeadlineEpochMs,
      until, [&] { return factory(original); });
}

ScopedVersionReadLease ScopedVersionReadLease::openOriginal(uint64_t size, std::string version,
    std::shared_ptr<StorageReadLease> lease, uint64_t taskDeadlineEpochMs,
    StorageReadLease::Deadline until, const StorageReadLease::ReaderFactory& factory) {
  if (!lease || !factory || !taskDeadlineEpochMs) {
    throw std::invalid_argument("Exact object reader requires its task and original owner lease");
  }
  auto deadline = lease->exactReadDeadline(taskDeadlineEpochMs);
  if (!deadline) throw ScopedRangeReadError(RangeStatus::DEADLINE);
  const auto taskUntil = deadline->callDeadline();
  if (!taskUntil) throw ScopedRangeReadError(RangeStatus::DEADLINE);
  // Provider factories verify their actual transport and original route.
  // Opening is joined within the one shared task/credential owner.
  auto reader = lease->openReader(std::min(until, *taskUntil), [&] {
    lease->requireReadActive(*deadline, until);
    auto opened = factory();
    lease->requireReadActive(*deadline, until);
    return opened;
  });
  return ScopedVersionReadLease(std::move(reader), std::move(lease), size, std::move(version),
      taskDeadlineEpochMs, std::move(deadline));
}

ScopedVersionReadLease::ScopedVersionReadLease(std::unique_ptr<ScopedObjectVersionReader> reader,
    std::shared_ptr<StorageReadLease> lease, uint64_t size, std::string version,
    uint64_t deadlineEpochMs, std::shared_ptr<const ScopedTaskReadDeadline> deadline)
    : reader_(std::move(reader)), lease_(std::move(lease)), size_(size), version_(std::move(version)),
      deadlineEpochMs_(deadlineEpochMs), deadline_(std::move(deadline)) {}

ObservedObjectStat ScopedVersionReadLease::statExact(StorageReadLease::Deadline until) const {
  return lease_->statExact(*reader_, version_, size_, deadlineEpochMs_, until);
}

void ScopedVersionReadLease::requireActive(StorageReadLease::Deadline until) const {
  lease_->requireReadActive(*deadline_, until);
}

void ScopedVersionReadLease::requestTaskCancel() const {
  lease_->requestTaskCancel();
}

RangeStatus ScopedVersionReadLease::readAt(uint64_t offset, std::span<uint8_t> destination,
    StorageReadLease::Deadline until) const {
  return lease_->readOriginalRange(*reader_, size_, *deadline_, offset, destination, until);
}

}  // namespace pangrova::resource
