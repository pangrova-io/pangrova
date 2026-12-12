// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include <arrow/array.h>
#include <arrow/buffer.h>
#include <arrow/type.h>

#include <cstdint>
#include <limits>
#include <memory>
#include <type_traits>
#include <utility>

namespace pangrova::columnar {

struct ListOffsetWindow32 {
  std::shared_ptr<arrow::Buffer> offsets;
  int64_t childStart;
  int64_t childLength;
  bool allocatedOffsets;
};

// A validated List, Map or LargeList may select a short child window far
// into its original values. Keep only that window for the Native int32
// layout. Ordinary zero-based offsets can be borrowed without allocation.
template <typename Array>
inline arrow::Result<ListOffsetWindow32> listOffsetWindow32(
    const Array& source, arrow::MemoryPool* pool) {
  using Offset = typename Array::offset_type;
  const auto* original = source.raw_value_offsets();
  if (original == nullptr) {
    // A null offsets buffer is Arrow's legal encoding of "no rows selected". An empty window
    // still needs one zero offset so the exported child keeps the layout the importer requires;
    // any visible row count without offsets has no representable window and must refuse.
    if (source.length() != 0) {
      return arrow::Status::Invalid(
          "List column selects ", source.length(), " rows but carries no offset buffer");
    }
    ARROW_ASSIGN_OR_RAISE(auto empty, arrow::AllocateBuffer(sizeof(int32_t), pool));
    *reinterpret_cast<int32_t*>(empty->mutable_data()) = 0;
    return ListOffsetWindow32{std::move(empty), 0, 0, true};
  }
  const int64_t begin = original[0];
  const int64_t end = original[source.length()];
  const int64_t length = end - begin;
  if (length > std::numeric_limits<int32_t>::max() ||
      source.length() > std::numeric_limits<int64_t>::max() / static_cast<int64_t>(sizeof(int32_t)) - 1) {
    return arrow::Status::CapacityError("Visible list exceeds Native list offset range");
  }
  const int64_t bytes = (source.length() + 1) * sizeof(int32_t);
  if constexpr (std::is_same_v<Offset, int32_t>) {
    if (begin == 0) {
      auto offsets = arrow::SliceBuffer(source.value_offsets(), source.offset() * sizeof(int32_t), bytes);
      return ListOffsetWindow32{std::move(offsets), begin, length, false};
    }
  }
  ARROW_ASSIGN_OR_RAISE(auto buffer, arrow::AllocateBuffer(bytes, pool));
  auto* offsets = reinterpret_cast<int32_t*>(buffer->mutable_data());
  for (int64_t row = 0; row <= source.length(); ++row) {
    offsets[row] = static_cast<int32_t>(original[row] - begin);
  }
  return ListOffsetWindow32{std::move(buffer), begin, length, true};
}

}  // namespace pangrova::columnar
