#pragma once

#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "engine/resource/ScopedSourceReaderFactory.h"
#include "engine/resource/storage/lease/ScopedTaskReadDeadline.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/split/ExactSourceIdentity.h"
#include "folly/CancellationToken.h"
#include "velox/common/file/File.h"

namespace pangrova::resource {

class ExactParquetRangeCache;

// DWIO reads an admitted immutable file through its task-owned versioned provider lease.
class ExactSourceReadFile final : public facebook::velox::ReadFile {
 public:
  static std::shared_ptr<ExactSourceReadFile> open(const protocol::v2::TaskRequest& task, size_t splitIndex,
      std::shared_ptr<TaskObjectReadBudget> budget,
      std::shared_ptr<facebook::velox::memory::MemoryPool> pool, folly::CancellationToken cancellation,
      const ScopedSourceReaderFactory& ossProvider = {});

  static std::shared_ptr<ExactSourceReadFile> open(const protocol::v2::DataSplit& selected,
      const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant, uint64_t deadlineEpochMs,
      std::shared_ptr<TaskObjectReadBudget> budget,
      std::shared_ptr<facebook::velox::memory::MemoryPool> pool, folly::CancellationToken cancellation,
      const ScopedSourceReaderFactory& ossProvider = {});

  static std::shared_ptr<ExactSourceReadFile> openPaimonMorMember(
      const split::ExactPaimonMorReadContext& group, size_t ordinal,
      std::shared_ptr<TaskObjectReadBudget> budget,
      std::shared_ptr<facebook::velox::memory::MemoryPool> pool, folly::CancellationToken cancellation);

  static std::shared_ptr<ExactSourceReadFile> openPaimonMorVector(
      const split::ExactPaimonMorReadContext& group, size_t ordinal,
      const protocol::v2::DeletionVectorReference& reference, std::shared_ptr<TaskObjectReadBudget> budget,
      std::shared_ptr<facebook::velox::memory::MemoryPool> pool, folly::CancellationToken cancellation);

  static std::shared_ptr<ExactSourceReadFile> openIcebergEqualityMember(
      const split::ExactIcebergEqualityReadContext& group, std::optional<size_t> dependency,
      std::shared_ptr<TaskObjectReadBudget> budget,
      std::shared_ptr<facebook::velox::memory::MemoryPool> pool, folly::CancellationToken cancellation);

  static std::shared_ptr<ExactSourceReadFile> openPaimonManifest(
      const split::ExactSourceReadContext& context, std::shared_ptr<TaskObjectReadBudget> budget,
      std::shared_ptr<facebook::velox::memory::MemoryPool> pool, folly::CancellationToken cancellation);

  static std::shared_ptr<ExactSourceReadFile> openPaimonDeletionVector(
      const split::ExactSourceReadContext& context, std::shared_ptr<TaskObjectReadBudget> budget,
      std::shared_ptr<facebook::velox::memory::MemoryPool> pool, folly::CancellationToken cancellation);

  std::string pread(uint64_t offset, uint64_t length,
      const facebook::velox::FileIoContext& context = {}) const override;
  std::string_view pread(uint64_t offset, uint64_t length, void* buffer,
      const facebook::velox::FileIoContext& context = {}) const override;
  uint64_t preadv(uint64_t offset, const std::vector<folly::Range<char*>>& buffers,
      const facebook::velox::FileIoContext& context = {}) const override;
  uint64_t preadv(folly::Range<const facebook::velox::common::Region*> regions,
      folly::Range<folly::IOBuf*> buffers,
      const facebook::velox::FileIoContext& context = {}) const override;

  bool hasPreadvAsync() const override { return false; }
  bool shouldCoalesce() const override { return false; }
  uint64_t size() const override { return size_; }
  uint64_t memoryUsage() const override { return sizeof(*this) + name_.capacity(); }
  std::string getName() const override { return name_; }
  uint64_t getNaturalReadSize() const override;

  // Metadata decoders must share this original owner's pool and live deadline.
  facebook::velox::memory::MemoryPool& requireDecodePool() const;
  void requireActive() const;

  // Verify a retained dependency's accepted raw SHA-256 on the same admitted
  // versioned handle. This consumes the existing pool and I/O budget.
  void requireContentSha256(std::string_view expected) const;


 private:
  using OriginalReader = std::function<std::unique_ptr<ScopedObjectVersionReader>()>;
  static std::shared_ptr<ExactSourceReadFile> openOriginal(const split::ExactSourceIdentity& source,
      uint64_t deadlineEpochMs, std::shared_ptr<TaskObjectReadBudget> budget,
      std::shared_ptr<facebook::velox::memory::MemoryPool> pool, folly::CancellationToken cancellation,
      const OriginalReader& readerFactory);

  ExactSourceReadFile(std::unique_ptr<ScopedObjectVersionReader> reader, std::string name, uint64_t size,
      std::shared_ptr<TaskObjectReadBudget> budget,
      std::shared_ptr<facebook::velox::memory::MemoryPool> pool, folly::CancellationToken cancellation,
      std::shared_ptr<const ScopedTaskReadDeadline> deadline);
  ScopedTaskReadDeadline::Deadline checkpoint() const;
  void readChunk(uint64_t offset, uint64_t length, char* destination, TaskObjectReadBudget::Attempt& attempt) const;
  void readVector(uint64_t offset, const std::vector<folly::Range<char*>>& buffers,
      TaskObjectReadBudget::Attempt& attempt) const;
  void readRange(uint64_t offset, uint64_t length, char* destination, TaskObjectReadBudget::Attempt& attempt) const;

  std::shared_ptr<const ExactParquetRangeCache> range_cache_;
  const std::unique_ptr<ScopedObjectVersionReader> reader_;
  const std::string name_;
  const uint64_t size_;
  const std::shared_ptr<const ScopedTaskReadDeadline> deadline_;
  const std::shared_ptr<TaskObjectReadBudget> budget_;
  const std::shared_ptr<facebook::velox::memory::MemoryPool> pool_;
  const folly::CancellationToken cancellation_;
};

}  // namespace pangrova::resource
