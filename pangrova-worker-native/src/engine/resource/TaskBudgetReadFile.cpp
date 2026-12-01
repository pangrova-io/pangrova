#include "engine/resource/TaskBudgetReadFile.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/TaskReadBuffer.h"

#include <algorithm>
#include <array>
#include <exception>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <openssl/crypto.h>
#include <openssl/evp.h>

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
  auto attempt = budget->begin(0, TaskObjectReadBudget::Operation::METADATA);
  attempt.startCall();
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
  std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> digest(EVP_MD_CTX_new(), EVP_MD_CTX_free);
  if (!digest || EVP_DigestInit_ex(digest.get(), EVP_sha256(), nullptr) != 1) {
    throw std::runtime_error("Cannot initialize task file qualification");
  }
  std::array<char, 64 * 1024> buffer;
  for (uint64_t offset = 0; offset < declaredLength;) {
    const auto length = std::min<uint64_t>(buffer.size(), declaredLength - offset);
    auto bytes = pread(offset, length, buffer.data());
    if (bytes.size() != length || EVP_DigestUpdate(digest.get(), bytes.data(), bytes.size()) != 1) {
      throw std::runtime_error("Task file qualification read was truncated");
    }
    offset += length;
  }
  std::array<unsigned char, EVP_MAX_MD_SIZE> actual{};
  unsigned int size = 0;
  if (EVP_DigestFinal_ex(digest.get(), actual.data(), &size) != 1 || size != expected.size() ||
      CRYPTO_memcmp(actual.data(), expected.data(), size) != 0) {
    throw std::runtime_error("Task file differs from its pinned SHA-256");
  }
  checkpoint(cancellation_, *budget_);
}

std::string_view TaskBudgetReadFile::pread(uint64_t offset, uint64_t length,
    void* buffer, const facebook::velox::FileIoContext& context) const {
  checkpoint(cancellation_, *budget_);
  addLength(offset, length);
  auto attempt = budget_->begin(length);
  attempt.startCall();
  const auto s3_context = s3ReadContext(context);
  auto output = input_->pread(offset, length, buffer, s3_context ? *s3_context : context);
  attempt.completeCall(output.size());
  checkpoint(cancellation_, *budget_);
  return output;
}

uint64_t TaskBudgetReadFile::preadv(uint64_t offset,
    const std::vector<folly::Range<char*>>& buffers,
    const facebook::velox::FileIoContext& context) const {
  checkpoint(cancellation_, *budget_);
  const auto bytes = requested(buffers);
  addLength(offset, bytes);
  auto attempt = budget_->begin(bytes);
  attempt.startCall();
  const auto s3_context = s3ReadContext(context);
  const auto output = input_->preadv(offset, buffers, s3_context ? *s3_context : context);
  attempt.completeCall(output);
  checkpoint(cancellation_, *budget_);
  return output;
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
    addLength(region.offset, region.length);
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
    forEachBoundedReadRange(region.offset, region.length, [&](uint64_t offset, uint64_t count) {
      checkpoint(cancellation_, *budget_);
      char* destination = owner->data() + (offset - region.offset);
      attempt.startCall();
      const auto read = input_->pread(offset, count, destination, s3_context ? *s3_context : context);
      attempt.completeCall(read.size());
      if (read.size() != count || !read.data()) {
        throw std::runtime_error("Task backend returned a truncated admitted region");
      }
      if (read.data() != destination) std::memmove(destination, read.data(), read.size());
      checkpoint(cancellation_, *budget_);
    });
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
    auto attempt = budget_->begin(bytes);
    // SDK hasPreadvAsync=false guarantees this branch is synchronous. Never
    // delegate a native async read whose caller-owned buffers may be released.
    attempt.startCall();
    const auto s3_context = s3ReadContext(context);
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
