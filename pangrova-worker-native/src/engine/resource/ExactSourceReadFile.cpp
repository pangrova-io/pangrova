#include "engine/resource/ExactSourceReadFile.h"
#include "engine/resource/ExactRangePlan.h"

#include <stdexcept>
#include <sys/uio.h>
#include "velox/common/memory/MemoryPool.h"

namespace pangrova::resource {
namespace {
// Region-returning DWIO reads allocate only admitted task-pool payloads.
// Ownership travels with IOBuf until the actual consumer releases it.
struct RegionPayload {
  std::shared_ptr<facebook::velox::memory::MemoryPool> pool;
  void* data = nullptr;
  int64_t size = 0;
  ~RegionPayload() noexcept {
    if (data) {
      try { pool->free(data, size); }
      catch (...) { std::terminate(); }
    }
  }
};
}  // namespace

std::shared_ptr<ExactSourceReadFile> ExactSourceReadFile::open(const protocol::v2::DataSplit& split,
    const std::string& canonicalStorage, const std::string& tenant,
    std::shared_ptr<TaskObjectReadBudget> budget,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool, folly::CancellationToken cancellation) {
  if (!budget || !pool || cancellation.isCancellationRequested()) {
    throw std::invalid_argument("Exact source requires an admitted, live task owner");
  }
  auto source = pangrova::split::requireExactSourceIdentity(split);
  // No network call at opening; hold the task owner's drain fence while
  // establishing the scoped transport, including cancellation and failure.
  auto opening = budget->begin(0, TaskObjectReadBudget::Operation::METADATA);
  ScopedArtifactStorage authority(canonicalStorage);
  auto reader = authority.openSourceReader(source, tenant);
  auto result = std::shared_ptr<ExactSourceReadFile>(new ExactSourceReadFile(
      std::move(reader), std::move(source.read_name), source.size, std::move(budget), std::move(pool), std::move(cancellation)));
  result->checkpoint();
  return result;
}

ExactSourceReadFile::ExactSourceReadFile(std::unique_ptr<ScopedObjectVersionReader> reader,
    std::string name, uint64_t size, std::shared_ptr<TaskObjectReadBudget> budget,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool, folly::CancellationToken cancellation)
    : reader_(std::move(reader)), name_(std::move(name)), size_(size), budget_(std::move(budget)),
      pool_(std::move(pool)), cancellation_(std::move(cancellation)) {}

void ExactSourceReadFile::checkpoint() const {
  if (cancellation_.isCancellationRequested() || budget_->stopped()) {
    throw std::runtime_error("Exact task source read cancelled");
  }
}

uint64_t ExactSourceReadFile::getNaturalReadSize() const { return kExactReadRangeBytes; }

void ExactSourceReadFile::readChunk(uint64_t offset, uint64_t length, char* destination,
    TaskObjectReadBudget::Attempt& attempt) const {
  checkpoint();
  ScopedRangeReadContext context;
  context.stopped = [this] { return cancellation_.isCancellationRequested() || budget_->stopped(); };
  context.beforeCall = [&attempt] { attempt.startCall(); };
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
  for (const auto& buffer : buffers) {
    checkpoint();
    if (buffer.data()) readRange(offset, buffer.size(), buffer.data(), attempt);
    offset += buffer.size();
  }
  checkpoint();
  return logical;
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
  }
  // One drain owner covers the entire logical vector, the output ownership
  // transfer, and all bounded backend calls. No coalesced gaps or async lease.
  auto attempt = budget_->begin(payload);
  bytesRead_ += payload;
  std::vector<std::unique_ptr<folly::IOBuf>> completed;
  completed.reserve(regions.size());
  for (const auto& region : regions) {
    checkpoint();
    std::unique_ptr<folly::IOBuf> output;
    forEachExactReadRange(size_, region.offset, region.length, [&](uint64_t offset, uint64_t count) {
      auto owner = std::make_unique<RegionPayload>();
      owner->pool = pool_;
      owner->size = static_cast<int64_t>(count);
      owner->data = pool_->allocate(owner->size);
      readChunk(offset, count, static_cast<char*>(owner->data), attempt);
      const iovec view{owner->data, static_cast<size_t>(count)};
      // The out-of-line IOV API keeps the allocator ABI inside Folly, as
      // in the existing Flight page lifetime adapter.
      auto part = folly::IOBuf::takeOwnershipIov(&view, 1, [](void*, void* context) {
        delete static_cast<RegionPayload*>(context);
      }, owner.get(), false);
      owner.release();
      if (!output) output = std::move(part);
      else output->appendToChain(std::move(part));
    });
    completed.push_back(output ? std::move(output) : folly::IOBuf::create(0));
  }
  checkpoint();
  for (size_t index = 0; index < completed.size(); ++index) buffers[index] = std::move(*completed[index]);
  checkpoint();
  return payload;
}

}  // namespace pangrova::resource
