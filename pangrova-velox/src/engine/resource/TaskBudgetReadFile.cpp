#include "engine/resource/TaskBudgetReadFile.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/TaskBudgetFileRanges.h"
#include "engine/resource/TaskReadBuffer.h"
#include "engine/resource/TaskPayloadReadRanges.h"
#include "engine/resource/TaskVectorReadRanges.h"

#include <array>
#include <exception>
#include <limits>
#include <span>
#include <stdexcept>

#include "folly/executors/InlineExecutor.h"
#include "velox/common/file/FileSystems.h"

namespace pangrova::resource {
namespace {
void checkpoint(const folly::CancellationToken& token, const TaskObjectReadBudget& budget) {
  if (token.isCancellationRequested()) throw std::runtime_error("Task backend read cancelled");
  if (budget.stopped()) throw ObjectReadRejected(ObjectReadRejected::Reason::CANCELLED);
}
uint64_t fileSize(const std::shared_ptr<facebook::velox::ReadFile>& input,
    const std::shared_ptr<TaskObjectReadBudget>& budget, const folly::CancellationToken& cancellation) {
  if (!input || !budget) throw std::invalid_argument("Task backend requires its admitted read owner");
  checkpoint(cancellation, *budget);
  auto attempt = budget->beginCall(0, TaskObjectReadBudget::Operation::METADATA);
  const auto size = input->size();
  attempt.completeCall(0);
  checkpoint(cancellation, *budget);
  return size;
}
uint64_t addLength(uint64_t total, uint64_t length) {
  if (length > std::numeric_limits<uint64_t>::max() - total) {
    throw std::runtime_error("Task backend read range overflows");
  }
  return total + length;
}
uint64_t requested(const std::vector<folly::Range<char*>>& buffers) {
  uint64_t bytes = 0;
  for (const auto& buffer : buffers) bytes = addLength(bytes, buffer.size());
  return bytes;  // Includes gaps that the provider may coalesce over.
}
}  // namespace

std::shared_ptr<TaskBudgetReadFile> TaskBudgetReadFile::open(
    facebook::velox::filesystems::FileSystem& filesystem, std::string_view path,
    const std::shared_ptr<TaskObjectReadBudget>& budget, const folly::CancellationToken& cancellation,
    std::optional<int64_t> file_size,
    std::shared_ptr<facebook::velox::memory::MemoryPool> region_pool) {
  if (!budget) throw std::invalid_argument("Task backend requires its admitted read owner");
  checkpoint(cancellation, *budget);
  auto opening = budget->begin(0, TaskObjectReadBudget::Operation::METADATA);
  opening.startCall();
  facebook::velox::filesystems::FileOptions options;
  options.fileSize = file_size;
  if (path.starts_with("s3://")) options.stats = budget->s3IoStats();
  auto file = filesystem.openFileForRead(path, options);
  opening.completeCall(0);
  checkpoint(cancellation, *budget);
  return std::make_shared<TaskBudgetReadFile>(
      std::move(file), budget, cancellation, options.stats, std::move(region_pool));
}

TaskBudgetReadFile::TaskBudgetReadFile(
    std::shared_ptr<facebook::velox::ReadFile> input,
    std::shared_ptr<TaskObjectReadBudget> budget, folly::CancellationToken cancellation,
    facebook::velox::IoStats* s3_io_stats,
    std::shared_ptr<facebook::velox::memory::MemoryPool> region_pool)
    : input_(std::move(input)), budget_(std::move(budget)), cancellation_(std::move(cancellation)),
      size_(fileSize(input_, budget_, cancellation_)), s3_io_stats_(s3_io_stats),
      region_pool_(std::move(region_pool)) {}

std::optional<facebook::velox::FileIoContext> TaskBudgetReadFile::s3ReadContext(
    const facebook::velox::FileIoContext& original) const {
  if (!s3_io_stats_) return std::nullopt;
  auto context = original;
  context.ioStats = s3_io_stats_;
  return context;
}

void TaskBudgetReadFile::verifySha256(std::string_view expected, uint64_t declaredLength) const {
  checkpoint(cancellation_, *budget_);
  if (expected.size() != 32 || declaredLength != size_) {
    throw std::runtime_error("Task file differs from its pinned length or SHA-256 declaration");
  }
  const FileContentIdentity identity{std::string(expected), declaredLength};
  std::array<char, 64 * 1024> buffer;
  const facebook::velox::FileIoContext context{};
  const auto s3_context = s3ReadContext(context);
  // Verification either admits the complete original length or performs no
  // backend read. This owner stays through the final digest; only actual
  // joined ranges report returned bytes and calls. No nested pread admission.
  copyAdmittedFileRanges(identity, buffer, *budget_,
      [&](uint64_t offset, std::span<char> window) {
        return input_->pread(offset, window.size(), window.data(), s3_context ? *s3_context : context);
      }, [](std::string_view) {}, [&] { checkpoint(cancellation_, *budget_); });
  checkpoint(cancellation_, *budget_);
}

std::string_view TaskBudgetReadFile::pread(uint64_t offset, uint64_t length,
    void* buffer, const facebook::velox::FileIoContext& context) const {
  checkpoint(cancellation_, *budget_);
  addLength(offset, length);
  const auto s3_context = s3ReadContext(context);
  const auto& read_context = s3_context ? *s3_context : context;
  if (length <= kExactReadRangeBytes) {
    // Ordinary small reads retain one admission/start and native result view.
    auto attempt = budget_->beginCall(length);
    auto output = input_->pread(offset, length, buffer, read_context);
    attempt.completeCall(output.size());
    checkpoint(cancellation_, *budget_);
    return output;
  }
  requireExactReadRange(size_, offset, length);
  if (!buffer || length > SIZE_MAX) throw std::invalid_argument("Invalid task backend read destination");
  auto attempt = budget_->begin(length);
  const auto destination = std::span<char>(static_cast<char*>(buffer), static_cast<size_t>(length));
  readBoundedTaskPayload(offset, destination, attempt,
      [&](uint64_t start, std::span<char> window) {
        return input_->pread(start, window.size(), window.data(), read_context);
      }, [&] { checkpoint(cancellation_, *budget_); });
  return {destination.data(), destination.size()};
}

uint64_t TaskBudgetReadFile::preadv(uint64_t offset,
    const std::vector<folly::Range<char*>>& buffers,
    const facebook::velox::FileIoContext& context) const {
  checkpoint(cancellation_, *budget_);
  const auto bytes = requested(buffers);
  addLength(offset, bytes);
  const auto s3_context = s3ReadContext(context);
  const auto& read_context = s3_context ? *s3_context : context;
  if (bytes <= kExactReadRangeBytes) {
    auto attempt = budget_->beginCall(bytes);
    const auto output = input_->preadv(offset, buffers, read_context);
    attempt.completeCall(output);
    checkpoint(cancellation_, *budget_);
    return output;
  }
  // The pinned ReadFile borrowed-vector contract permits a short EOF read.
  // Retain that backend result rather than converting the span into an exact region.
  auto attempt = budget_->begin(bytes);
  return readBoundedTaskVector(offset, buffers, attempt,
      [&](uint64_t start, const std::vector<folly::Range<char*>>& window) {
        return input_->preadv(start, window, read_context);
      }, [&] { checkpoint(cancellation_, *budget_); });
}

uint64_t TaskBudgetReadFile::preadv(
    folly::Range<const facebook::velox::common::Region*> regions,
    folly::Range<folly::IOBuf*> buffers,
    const facebook::velox::FileIoContext& context) const {
  checkpoint(cancellation_, *budget_);
  if (regions.size() != buffers.size()) {
    throw std::invalid_argument("Task backend regions require one output buffer per range");
  }
  uint64_t bytes = 0;
  for (const auto& region : regions) {
    // Owning regions require complete outputs. Validate their entire
    // original file extent before reserving bytes or entering the backend.
    requireExactReadRange(size_, region.offset, region.length);
    bytes = addLength(bytes, region.length);
    if (region.length != 0) (void)TaskReadBuffer::checkedSize(region.length);
  }
  if (bytes != 0 && !region_pool_) {
    throw std::invalid_argument("Task backend owned regions require the actual task pool");
  }
  auto attempt = budget_->begin(bytes);
  const auto s3_context = s3ReadContext(context);
  std::vector<std::unique_ptr<folly::IOBuf>> completed;
  completed.reserve(regions.size());
  // DWIO expects one contiguous output per requested region. Charge that
  // payload to the live leaf pool, but join only bounded backend calls.
  for (const auto& region : regions) {
    checkpoint(cancellation_, *budget_);
    if (region.length == 0) {
      completed.push_back(folly::IOBuf::create(0));
      continue;
    }
    auto owner = std::make_unique<TaskReadBuffer>(region_pool_, region.length);
    readBoundedTaskPayload(region.offset, {owner->data(), owner->size()}, attempt,
        [&](uint64_t offset, std::span<char> window) {
          return input_->pread(offset, window.size(), window.data(), s3_context ? *s3_context : context);
        }, [&] { checkpoint(cancellation_, *budget_); });
    completed.push_back(takeTaskReadBuffer(std::move(owner)));
  }
  // The final pre-publication checkpoint is this successful batch's
  // linearization point; moving the already complete outputs cannot fail.
  checkpoint(cancellation_, *budget_);
  if (!publishCompletedReadBuffers(buffers, completed)) {
    throw std::logic_error("Incomplete task read output batch");
  }
  return bytes;
}

folly::SemiFuture<uint64_t> TaskBudgetReadFile::preadvAsync(uint64_t offset,
    const std::vector<folly::Range<char*>>& buffers,
    const facebook::velox::FileIoContext& context) const {
  try {
    checkpoint(cancellation_, *budget_);
    if (input_->hasPreadvAsync()) {
      throw std::runtime_error("Task backend native async reads require an admitted buffer owner");
    }
    const auto bytes = requested(buffers);
    addLength(offset, bytes);
    if (bytes > kExactReadRangeBytes) {
      // Borrowed destinations never outlive this synchronous bounded transfer.
      return folly::SemiFuture<uint64_t>(preadv(offset, buffers, context));
    }
    // SDK hasPreadvAsync=false guarantees this branch is synchronous. Never
    // delegate a native async read whose caller-owned buffers may be released.
    const auto s3_context = s3ReadContext(context);
    auto attempt = budget_->beginCall(bytes);
    return input_->preadvAsync(offset, buffers, s3_context ? *s3_context : context)
        .via(&folly::InlineExecutor::instance())
        .thenTry([attempt = std::move(attempt), input = input_, token = cancellation_, budget = budget_]
            (folly::Try<uint64_t>&& outcome) mutable {
          (void)input;
          const auto bytes = outcome.value();
          attempt.completeCall(bytes);
          checkpoint(token, *budget);
          return bytes;
        }).semi();
  } catch (...) {
    return folly::makeSemiFuture<uint64_t>(folly::exception_wrapper(std::current_exception()));
  }
}

}  // namespace pangrova::resource
