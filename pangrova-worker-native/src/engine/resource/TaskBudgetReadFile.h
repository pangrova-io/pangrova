#pragma once

#include <memory>
#include <optional>
#include <string_view>

#include "folly/CancellationToken.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "velox/common/file/File.h"

namespace facebook::velox::memory { class MemoryPool; }

namespace facebook::velox::filesystems {
class FileSystem;
}

namespace pangrova::resource {

/** Wraps the actual backend; cache hits above this file perform no backend request. */
class TaskBudgetReadFile final : public facebook::velox::ReadFile {
 public:
  static std::shared_ptr<TaskBudgetReadFile> open(facebook::velox::filesystems::FileSystem& filesystem,
      std::string_view path, const std::shared_ptr<TaskObjectReadBudget>& budget,
      const folly::CancellationToken& cancellation, std::optional<int64_t> file_size = {},
      std::shared_ptr<facebook::velox::memory::MemoryPool> region_pool = nullptr);
  TaskBudgetReadFile(std::shared_ptr<facebook::velox::ReadFile> input,
      std::shared_ptr<TaskObjectReadBudget> budget, folly::CancellationToken cancellation,
      facebook::velox::IoStats* s3_io_stats = nullptr,
      std::shared_ptr<facebook::velox::memory::MemoryPool> region_pool = nullptr);
  using facebook::velox::ReadFile::pread;
  void verifySha256(std::string_view expected, uint64_t declaredLength) const;
  std::string_view pread(uint64_t offset, uint64_t length, void* buffer,
      const facebook::velox::FileIoContext& context = {}) const override;
  uint64_t preadv(uint64_t offset, const std::vector<folly::Range<char*>>& buffers,
      const facebook::velox::FileIoContext& context = {}) const override;
  uint64_t preadv(folly::Range<const facebook::velox::common::Region*> regions,
      folly::Range<folly::IOBuf*> buffers,
      const facebook::velox::FileIoContext& context = {}) const override;
  folly::SemiFuture<uint64_t> preadvAsync(uint64_t offset,
      const std::vector<folly::Range<char*>>& buffers,
      const facebook::velox::FileIoContext& context = {}) const override;
  // This DWIO boundary supports synchronous backend reads only. Native async
  // requires a caller buffer owner contract that this ReadFile API cannot supply.
  bool hasPreadvAsync() const override { return false; }
  bool shouldCoalesce() const override { return input_->shouldCoalesce(); }
  uint64_t size() const override { return size_; }
  uint64_t memoryUsage() const override { return input_->memoryUsage(); }
  uint64_t bytesRead() const override { return input_->bytesRead(); }
  void resetBytesRead() override { input_->resetBytesRead(); }
  std::string getName() const override { return input_->getName(); }
  uint64_t getNaturalReadSize() const override { return input_->getNaturalReadSize(); }
 private:
  std::optional<facebook::velox::FileIoContext> s3ReadContext(
      const facebook::velox::FileIoContext& original) const;

  const std::shared_ptr<facebook::velox::ReadFile> input_;
  const std::shared_ptr<TaskObjectReadBudget> budget_;
  const folly::CancellationToken cancellation_;
  const uint64_t size_;
  facebook::velox::IoStats* const s3_io_stats_;
  const std::shared_ptr<facebook::velox::memory::MemoryPool> region_pool_;
};

}  // namespace pangrova::resource
