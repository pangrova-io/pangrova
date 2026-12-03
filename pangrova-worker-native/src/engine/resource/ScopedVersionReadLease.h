#pragma once

#include <span>
#include <memory>
#include <string>
#include "engine/resource/ScopedSourceReaderFactory.h"
#include "engine/resource/ScopedTaskReadDeadline.h"
#include "engine/resource/StorageReadLease.h"

#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::resource {

// Generic task/credential lease entry point for the isolated exact-version
// provider cohort. A caller using this entry point must not reserve the same
// logical bytes again through ExactSourceReadFile or another outer budget.
class ScopedVersionReadLease final {
 public:
  using Factory = ScopedSourceReaderFactory;
  static ScopedVersionReadLease open(const protocol::v2::TaskRequest& task, size_t splitIndex,
      std::shared_ptr<StorageReadLease> lease, const Factory& factory);
  RangeStatus readAt(uint64_t offset, std::span<uint8_t> destination,
      StorageReadLease::Deadline until) const;
  // Positive historical metadata is an explicit call, never an empty read.
  ObservedObjectStat statExact(StorageReadLease::Deadline until) const;

 private:
  ScopedVersionReadLease(std::unique_ptr<ScopedObjectVersionReader> reader,
      std::shared_ptr<StorageReadLease> lease, uint64_t size, std::string version,
      uint64_t deadlineEpochMs, std::shared_ptr<const ScopedTaskReadDeadline> deadline);
  const std::unique_ptr<ScopedObjectVersionReader> reader_;
  const std::shared_ptr<StorageReadLease> lease_;
  const uint64_t size_;
  const std::string version_;
  const uint64_t deadlineEpochMs_;
  const std::shared_ptr<const ScopedTaskReadDeadline> deadline_;
};

}  // namespace pangrova::resource
