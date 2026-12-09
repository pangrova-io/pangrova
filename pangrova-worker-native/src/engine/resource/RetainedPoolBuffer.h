// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cstddef>
#include <cstdint>
#include <exception>
#include <limits>
#include <memory>
#include <new>
#include <span>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>

namespace pangrova::resource {

// One caller-owned read payload. The pool itself stays alive until the
// eventual transport/IOBuf release, not just until the file reader returns.
template <typename Pool>
class RetainedPoolBuffer final {
 public:
  RetainedPoolBuffer(std::shared_ptr<Pool> pool, uint64_t bytes)
      : pool_(std::move(pool)), size_(checkedSize(bytes)) {
    if (!pool_) throw std::invalid_argument("Owned read buffer requires its live task pool");
    data_ = pool_->allocate(size_);
    if (!data_) throw std::bad_alloc();
  }
  RetainedPoolBuffer(const RetainedPoolBuffer&) = delete;
  RetainedPoolBuffer& operator=(const RetainedPoolBuffer&) = delete;
  ~RetainedPoolBuffer() noexcept {
    try { pool_->free(data_, size_); }
    catch (...) { std::terminate(); }
  }

  static int64_t checkedSize(uint64_t bytes) {
    if (bytes == 0 || bytes > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
        bytes > static_cast<uint64_t>(std::numeric_limits<size_t>::max())) {
      throw std::invalid_argument("Owned read buffer exceeds its addressable positive domain");
    }
    return static_cast<int64_t>(bytes);
  }

  char* data() const noexcept { return static_cast<char*>(data_); }
  size_t size() const noexcept { return static_cast<size_t>(size_); }

  static void release(void*, void* context) noexcept {
    delete static_cast<RetainedPoolBuffer*>(context);
  }

 private:
  const std::shared_ptr<Pool> pool_;
  const int64_t size_;
  void* data_ = nullptr;
};

// A synchronous file operation borrows one scratch window. Task callers
// charge it to their real pool, while existing standalone tools explicitly
// retain heap ownership. The callback must not retain the span.
template <typename Pool, typename Operation>
auto withRetainedPoolScratch(std::shared_ptr<Pool> pool, uint64_t bytes, Operation&& operation) {
  if (pool) {
    RetainedPoolBuffer<Pool> scratch(std::move(pool), bytes);
    return std::forward<Operation>(operation)(std::span<char>(scratch.data(), scratch.size()));
  }
  std::vector<char> scratch(static_cast<size_t>(RetainedPoolBuffer<Pool>::checkedSize(bytes)));
  return std::forward<Operation>(operation)(std::span<char>(scratch.data(), scratch.size()));
}

// Owner-independent final publication, shared by ordinary and exact Native
// readers. Validation occurs before any caller output changes; a successful
// batch transfers only already joined buffers by nonthrowing move.
template <typename Destination, typename Buffer>
bool publishCompletedReadBuffers(Destination& destination,
    std::vector<std::unique_ptr<Buffer>>& completed) noexcept {
  static_assert(std::is_nothrow_assignable_v<decltype(destination[0]), Buffer&&>);
  if (destination.size() != completed.size()) return false;
  for (const auto& buffer : completed) if (!buffer) return false;
  for (size_t index = 0; index < completed.size(); ++index) destination[index] = std::move(*completed[index]);
  return true;
}

}  // namespace pangrova::resource
