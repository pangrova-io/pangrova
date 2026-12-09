#pragma once

#include <arrow/buffer.h>
#include <arrow/memory_pool.h>

#include <memory>
#include <utility>

namespace pangrova::memory {
// Arrow Buffer borrows its allocator. Preserve the allocator until the last
// view/export releases the actual buffer; destroy the buffer before its pool.
inline std::shared_ptr<arrow::Buffer> retainArrowBuffer(
    std::shared_ptr<arrow::Buffer> buffer, std::shared_ptr<arrow::MemoryPool> pool) {
  struct Owner {
    std::shared_ptr<arrow::MemoryPool> pool;
    std::shared_ptr<arrow::Buffer> buffer;
  };
  if (!buffer) return nullptr;
  auto owner = std::make_shared<Owner>(Owner{std::move(pool), std::move(buffer)});
  return std::shared_ptr<arrow::Buffer>(owner, owner->buffer.get());
}
}  // namespace pangrova::memory
