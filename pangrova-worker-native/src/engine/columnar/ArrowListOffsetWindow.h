// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include <arrow/array.h>
#include <arrow/buffer.h>
#include <arrow/type.h>

#include <cstdint>
#include <limits>
#include <memory>
#include <utility>

namespace pangrova::columnar {

struct ListOffsetWindow32 {
  std::shared_ptr<arrow::Buffer> offsets;
  int64_t childStart;
  int64_t childLength;
};

// A validated LargeList may select a small child window far into its original
// values. Normalize only that window for the Native int32 list layout.
inline arrow::Result<ListOffsetWindow32> largeListOffsetWindow32(
    const arrow::LargeListArray& source, arrow::MemoryPool* pool) {
  const auto* original = source.raw_value_offsets();
  const int64_t begin = original[0];
  const int64_t end = original[source.length()];
  const int64_t length = end - begin;
  if (length > std::numeric_limits<int32_t>::max() ||
      source.length() > std::numeric_limits<int64_t>::max() / static_cast<int64_t>(sizeof(int32_t)) - 1) {
    return arrow::Status::CapacityError("Visible large list exceeds Native list offset range");
  }
  ARROW_ASSIGN_OR_RAISE(auto buffer, arrow::AllocateBuffer(
      (source.length() + 1) * sizeof(int32_t), pool));
  auto* offsets = reinterpret_cast<int32_t*>(buffer->mutable_data());
  for (int64_t row = 0; row <= source.length(); ++row) {
    offsets[row] = static_cast<int32_t>(original[row] - begin);
  }
  return ListOffsetWindow32{std::move(buffer), begin, length};
}

}  // namespace pangrova::columnar
