#pragma once

#include <arrow/array.h>
#include <arrow/buffer.h>
#include <arrow/memory_pool.h>
#include <arrow/record_batch.h>

#include <memory>
#include <utility>
#include <vector>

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

namespace detail {
inline std::shared_ptr<arrow::ArrayData> retainedArrowArray(
    const std::shared_ptr<arrow::ArrayData>& data,
    const std::shared_ptr<arrow::MemoryPool>& pool) {
  auto result = data->Copy();
  for (auto& buffer : result->buffers) buffer = retainArrowBuffer(std::move(buffer), pool);
  for (auto& child : result->child_data) child = retainedArrowArray(child, pool);
  if (result->dictionary) result->dictionary = retainedArrowArray(result->dictionary, pool);
  return result;
}
}  // namespace detail

// No physical data is copied: each immutable array buffer shares its original
// storage and retains the allocator used by the producing task.
inline std::shared_ptr<arrow::RecordBatch> retainArrowBatch(
    const std::shared_ptr<arrow::RecordBatch>& batch,
    const std::shared_ptr<arrow::MemoryPool>& pool) {
  std::vector<std::shared_ptr<arrow::Array>> columns;
  columns.reserve(batch->num_columns());
  for (const auto& column : batch->columns()) {
    columns.push_back(arrow::MakeArray(detail::retainedArrowArray(column->data(), pool)));
  }
  return arrow::RecordBatch::Make(batch->schema(), batch->num_rows(), std::move(columns));
}
}  // namespace pangrova::memory
