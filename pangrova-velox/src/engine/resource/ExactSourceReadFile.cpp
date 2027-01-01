#include "engine/resource/ExactSourceReadFile.h"
#include "engine/resource/ExactParquetRangeCache.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/FileContentIdentity.h"
#include "engine/resource/TaskReadBuffer.h"
#include "engine/resource/TaskVectorReadRanges.h"
#include "engine/resource/WorkerStorageAuthority.h"
#include "velox/common/base/Exceptions.h"

#include <algorithm>
#include <new>
#include <stdexcept>
#include <utility>

namespace pangrova::resource {
std::shared_ptr<ExactSourceReadFile> ExactSourceReadFile::open(const protocol::v2::TaskRequest& task,
    size_t splitIndex, std::shared_ptr<TaskObjectReadBudget> budget,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool, folly::CancellationToken cancellation,
    const ScopedSourceReaderFactory& ossProvider) {
  if (splitIndex >= static_cast<size_t>(task.splits_size())) {
    throw std::invalid_argument("Exact source requires an admitted, live task owner");
  }
  const auto& selected = task.splits(static_cast<int>(splitIndex));
  const auto& tenant = task.security().tenant_id();
  const auto& storage = selectWorkerLocalStorageAuthority(task.worker_local_storage_bindings(),
      selected.catalog(), tenant);
  return open(selected, storage, tenant, task.deadline_epoch_ms(), std::move(budget),
      std::move(pool), std::move(cancellation), ossProvider);
}

std::shared_ptr<ExactSourceReadFile> ExactSourceReadFile::open(const protocol::v2::DataSplit& selected,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant, uint64_t deadlineEpochMs,
    std::shared_ptr<TaskObjectReadBudget> budget, std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
    folly::CancellationToken cancellation, const ScopedSourceReaderFactory& ossProvider) {
  if (!budget || !pool || tenant.empty() || cancellation.isCancellationRequested() ||
      (!budget->tenantId().empty() && budget->tenantId() != tenant)) {
    throw std::invalid_argument("Exact source requires an admitted, live task owner");
  }
  const auto source = split::requireExactSourceIdentity(selected);
  auto original = openOriginal(source, deadlineEpochMs, std::move(budget), std::move(pool), std::move(cancellation),
      [&] { return openScopedSourceReader(selected, storage, tenant, ossProvider); });
#if PANGROVA_HAS_VELOX_ASYNC_CACHE
  // Only the whole-file Iceberg open above can reach this path. Group members and
  // delete dependencies are opened separately and never acquire range cache IDs.
  if (!selected.file_detail().has_system_table()) {
    original->range_cache_ = ExactParquetRangeCache::forOriginal(source, tenant, *original->budget_);
  }
#endif
  return original;
}

std::shared_ptr<ExactSourceReadFile> ExactSourceReadFile::openPaimonMorMember(
    const split::ExactPaimonMorReadContext& group, size_t ordinal, std::shared_ptr<TaskObjectReadBudget> budget,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool, folly::CancellationToken cancellation) {
  return openOriginal(group.member(ordinal), group.deadlineEpochMs(), std::move(budget), std::move(pool),
      std::move(cancellation), [&] { return openScopedPaimonMorSourceReader(group, ordinal); });
}

std::shared_ptr<ExactSourceReadFile> ExactSourceReadFile::openPaimonMorVector(
    const split::ExactPaimonMorReadContext& group, size_t ordinal,
    const protocol::v2::DeletionVectorReference& reference, std::shared_ptr<TaskObjectReadBudget> budget,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool, folly::CancellationToken cancellation) {
  return openOriginal(*group.vectorFor(ordinal, &reference), group.deadlineEpochMs(), std::move(budget),
      std::move(pool), std::move(cancellation), [&] { return openScopedPaimonMorVector(group, ordinal, reference); });
}

std::shared_ptr<ExactSourceReadFile> ExactSourceReadFile::openIcebergEqualityMember(
    const split::ExactIcebergEqualityReadContext& group, std::optional<size_t> dependency,
    std::shared_ptr<TaskObjectReadBudget> budget,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool, folly::CancellationToken cancellation) {
  return openOriginal(dependency ? group.dependency(*dependency) : group.data(), group.deadlineEpochMs(),
      std::move(budget), std::move(pool), std::move(cancellation),
      [&] { return openScopedIcebergEqualityMember(group, dependency); });
}

std::shared_ptr<ExactSourceReadFile> ExactSourceReadFile::openPaimonManifest(
    const split::ExactSourceReadContext& context, std::shared_ptr<TaskObjectReadBudget> budget,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool, folly::CancellationToken cancellation) {
  const auto& metadata = context.split.file_detail().system_table().paimon_accepted_snapshot();
  if (!budget || !context.storage || metadata.tenant_id().empty() ||
      metadata.tenant_id() != context.storage->tenant_id() ||
      (!budget->tenantId().empty() && budget->tenantId() != metadata.tenant_id())) {
    throw std::invalid_argument("Paimon metadata lacks its original tenant");
  }
  const auto source = split::requirePaimonManifestIdentity(context.split);
  return openOriginal(source, context.deadline_epoch_ms, std::move(budget), std::move(pool),
      std::move(cancellation), [&] { return openScopedPaimonManifestReader(context); });
}

std::shared_ptr<ExactSourceReadFile> ExactSourceReadFile::openPaimonDeletionVector(
    const split::ExactSourceReadContext& context, std::shared_ptr<TaskObjectReadBudget> budget,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool, folly::CancellationToken cancellation) {
  const auto vector = split::requirePaimonExactDeletionVectorIdentity(context.split);
  return openOriginal(vector, context.deadline_epoch_ms, std::move(budget), std::move(pool), std::move(cancellation),
      [&] { return openScopedPaimonDeletionVectorReader(context); });
}

std::shared_ptr<ExactSourceReadFile> ExactSourceReadFile::openOriginal(const split::ExactSourceIdentity& source,
    uint64_t deadlineEpochMs, std::shared_ptr<TaskObjectReadBudget> budget,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool, folly::CancellationToken cancellation,
    const OriginalReader& readerFactory) {
  if (!budget || !pool || cancellation.isCancellationRequested()) {
    throw std::invalid_argument("Exact source requires an admitted, live task owner");
  }
  auto deadline = budget->exactReadDeadline(deadlineEpochMs);
  if (!deadline || !deadline->callDeadline()) throw ScopedRangeReadError(RangeStatus::DEADLINE);
  // No network call at opening; keep the same task's drain fence through
  // provider construction and the final authority/deadline checkpoint.
  auto opening = budget->begin(0, TaskObjectReadBudget::Operation::METADATA);
  if (cancellation.isCancellationRequested() || budget->stopped()) {
    throw ScopedRangeReadError(RangeStatus::REVOKED);
  }
  if (!deadline->callDeadline()) throw ScopedRangeReadError(RangeStatus::DEADLINE);
  auto reader = readerFactory();
  auto result = std::shared_ptr<ExactSourceReadFile>(new ExactSourceReadFile(
      std::move(reader), source.read_name, source.size, std::move(budget), std::move(pool),
      std::move(cancellation), std::move(deadline)));
  result->checkpoint();
  return result;
}

ExactSourceReadFile::ExactSourceReadFile(std::unique_ptr<ScopedObjectVersionReader> reader,
    std::string name, uint64_t size, std::shared_ptr<TaskObjectReadBudget> budget,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool, folly::CancellationToken cancellation,
    std::shared_ptr<const ScopedTaskReadDeadline> deadline)
    : reader_(std::move(reader)), name_(std::move(name)), size_(size), deadline_(std::move(deadline)),
      budget_(std::move(budget)), pool_(std::move(pool)), cancellation_(std::move(cancellation)) {}

ScopedTaskReadDeadline::Deadline ExactSourceReadFile::checkpoint() const {
  if (cancellation_.isCancellationRequested() || budget_->stopped()) {
    throw ScopedRangeReadError(RangeStatus::REVOKED);
  }
  const auto until = deadline_->callDeadline();
  if (!until) throw ScopedRangeReadError(RangeStatus::DEADLINE);
  return *until;
}

facebook::velox::memory::MemoryPool& ExactSourceReadFile::requireDecodePool() const {
  checkpoint();
  return *pool_;
}

void ExactSourceReadFile::requireActive() const {
  checkpoint();
}

void ExactSourceReadFile::requireContentSha256(std::string_view expected) const {
  requireActive();
  if (size_ == 0 || expected.size() != 32) {
    throw std::invalid_argument("Exact source requires a non-empty object and accepted SHA-256");
  }
  constexpr uint64_t kProofWindowBytes = 256 * 1024;
  TaskReadBuffer scratch(pool_, std::min(size_, kProofWindowBytes));
  copyExactFileRanges({std::string(expected), size_}, std::span<char>(scratch.data(), scratch.size()),
      [this](uint64_t offset, std::span<char> window) { return pread(offset, window.size(), window.data()); },
      [](std::string_view) {}, [this] { requireActive(); });
}

uint64_t ExactSourceReadFile::getNaturalReadSize() const { return kExactReadRangeBytes; }

void ExactSourceReadFile::readChunk(uint64_t offset, uint64_t length, char* destination,
    TaskObjectReadBudget::Attempt& attempt) const {
  ScopedRangeReadContext context;
  context.deadline = checkpoint();
  context.stopped = [this] { return cancellation_.isCancellationRequested() || budget_->stopped(); };
  context.beforeCall = [this, &attempt] {
    checkpoint();
    attempt.startCall();
  };
#if PANGROVA_HAS_VELOX_ASYNC_CACHE
  if (range_cache_) {
    range_cache_->read(offset, length, destination, *reader_, *budget_, attempt, context,
        [this] { requireActive(); });
    return;
  }
#endif
  reader_->readRange(offset, length, destination, context);
  attempt.completeCall(length);
  checkpoint();
}

void ExactSourceReadFile::readRange(uint64_t offset, uint64_t length, char* destination,
    TaskObjectReadBudget::Attempt& attempt) const {
  forEachExactReadRange(size_, offset, length, [&](uint64_t start, uint64_t count) {
    readChunk(start, count, destination + (start - offset), attempt);
  });
}

std::string ExactSourceReadFile::pread(uint64_t offset, uint64_t length,
    const facebook::velox::FileIoContext&) const {
  checkpoint();
  requireExactReadRange(size_, offset, length);
  if (length > kExactReadRangeBytes) {
    throw std::invalid_argument("Exact source owning string read exceeds bounded payload");
  }
  if (length == 0) return {};
  auto attempt = budget_->begin(length);
  bytesRead_ += length;
  std::string result(static_cast<size_t>(length), '\0');
  readRange(offset, length, result.data(), attempt);
  checkpoint();
  return result;
}

std::string_view ExactSourceReadFile::pread(uint64_t offset, uint64_t length, void* buffer,
    const facebook::velox::FileIoContext&) const {
  checkpoint();
  requireExactReadRange(size_, offset, length);
  if (length == 0) return {};
  if (!buffer || length > SIZE_MAX) throw std::invalid_argument("Invalid exact source read destination");
  auto attempt = budget_->begin(length);
  bytesRead_ += length;
  auto* destination = static_cast<char*>(buffer);
  readRange(offset, length, destination, attempt);
  checkpoint();
  return {destination, static_cast<size_t>(length)};
}

uint64_t ExactSourceReadFile::preadv(uint64_t offset, const std::vector<folly::Range<char*>>& buffers,
    const facebook::velox::FileIoContext&) const {
  checkpoint();
  uint64_t logical = 0;
  uint64_t payload = 0;
  // Velox null ranges are skips. Validate the complete vector before any
  // provider call and charge only the explicitly requested payload bytes.
  for (const auto& buffer : buffers) {
    logical = exactReadAdd(logical, buffer.size());
    if (buffer.data()) payload = exactReadAdd(payload, buffer.size());
  }
  requireExactReadRange(size_, offset, logical);
  auto attempt = budget_->begin(payload);
  bytesRead_ += payload;
  readVector(offset, buffers, attempt);
  return logical;
}

void ExactSourceReadFile::readVector(uint64_t offset, const std::vector<folly::Range<char*>>& buffers,
    TaskObjectReadBudget::Attempt& attempt) const {
  readBoundedExactBorrowedVector(offset, buffers,
      [&](uint64_t start, uint64_t count, char* destination) {
        readChunk(start, count, destination, attempt);
      }, [&](uint64_t count) -> std::unique_ptr<TaskReadBuffer> {
        try {
          return std::make_unique<TaskReadBuffer>(pool_, count);
        } catch (const std::bad_alloc&) {
          return {};
        } catch (const facebook::velox::VeloxRuntimeError& failure) {
          if (failure.errorCode() != facebook::velox::error_code::kMemCapExceeded) throw;
          return {};
        }
      }, [&] { checkpoint(); });
}

uint64_t ExactSourceReadFile::preadv(folly::Range<const facebook::velox::common::Region*> regions,
    folly::Range<folly::IOBuf*> buffers, const facebook::velox::FileIoContext&) const {
  checkpoint();
  if (regions.size() != buffers.size()) {
    throw std::invalid_argument("Exact source vector requires one output per region");
  }
  uint64_t payload = 0;
  for (const auto& region : regions) {
    requireExactReadRange(size_, region.offset, region.length);
    payload = exactReadAdd(payload, region.length);
    if (region.length != 0) (void)TaskReadBuffer::checkedSize(region.length);
  }
  // One drain owner covers the entire logical vector, the output ownership
  // transfer, and all bounded backend calls. No coalesced gaps or async lease.
  auto attempt = budget_->begin(payload);
  bytesRead_ += payload;
  std::vector<std::unique_ptr<folly::IOBuf>> completed;
  completed.reserve(regions.size());
  std::vector<folly::Range<char*>> slices;
  for (size_t index = 0; index < regions.size();) {
    checkpoint();
    const auto& region = regions[index];
    if (region.length == 0) {
      completed.push_back(folly::IOBuf::create(0));
      ++index;
      continue;
    }
    // Preserve exact cache keys and per-hit version checks. Uncached
    // neighbors may share a provider call, never an output allocation.
    const auto end = range_cache_ ? index + 1 : adjacentExactRegionEnd(regions, index);
    if (end == index + 1) {
      auto owner = std::make_unique<TaskReadBuffer>(pool_, region.length);
      readRange(region.offset, region.length, owner->data(), attempt);
      completed.push_back(takeTaskReadBuffer(std::move(owner)));
      ++index;
      continue;
    }
    slices.clear();
    slices.reserve(end - index);
    for (; index < end; ++index) {
      checkpoint();
      auto owner = std::make_unique<TaskReadBuffer>(pool_, regions[index].length);
      slices.emplace_back(owner->data(), owner->size());
      completed.push_back(takeTaskReadBuffer(std::move(owner)));
    }
    readVector(region.offset, slices, attempt);
  }
  // The final pre-publication checkpoint is this successful batch's
  // linearization point; moving the already complete outputs cannot fail.
  checkpoint();
  if (!publishCompletedReadBuffers(buffers, completed)) {
    throw std::logic_error("Incomplete task read output batch");
  }
  return payload;
}

}  // namespace pangrova::resource
