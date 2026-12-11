// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include <arrow/array.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/buffer.h>
#include <arrow/type.h>
#include <arrow/util/bitmap_ops.h>
#include <cstdint>
#include <memory>

namespace pangrova::columnar {

inline arrow::Result<std::shared_ptr<arrow::Buffer>> fixedVectorValidity(
    const arrow::ArrayData& from, arrow::MemoryPool* pool) {
  const auto& bitmap = from.buffers.at(0);
  if (!bitmap || from.offset == 0) return bitmap;
  if (from.offset % 8 == 0) {
    return arrow::SliceBuffer(bitmap, from.offset / 8, (from.length + 7) / 8);
  }
  return arrow::internal::CopyBitmap(pool, bitmap->data(), from.offset, from.length);
}

// Bounded physical LIST -> explicitly declared floating-point FixedSizeList.
// The caller validates logical type and the visible child nullability.
template <typename ArrowType>
arrow::Result<std::shared_ptr<arrow::Array>> bindSparseFixedVectorValues(
    const arrow::ListArray& list, int64_t dimension, arrow::MemoryPool* pool) {
  const auto& source = static_cast<const arrow::NumericArray<ArrowType>&>(*list.values());
  arrow::NumericBuilder<ArrowType> builder(pool);
  // Reserve the final child once. Consecutive valid rows already reference a
  // contiguous interval of the source child; Arrow can append its values and
  // exact validity bitmap directly, including a non-zero child slice offset.
  ARROW_RETURN_NOT_OK(builder.Reserve(list.length() * dimension));
  for (int64_t start = 0; start < list.length();) {
    const bool isNull = list.IsNull(start);
    int64_t end = start + 1;
    while (end < list.length() && list.IsNull(end) == isNull) ++end;
    const auto length = (end - start) * dimension;
    if (isNull) {
      ARROW_RETURN_NOT_OK(builder.AppendNulls(length));
    } else {
      const auto offset = list.value_offset(start);
      ARROW_RETURN_NOT_OK(builder.AppendValues(source.raw_values() + offset, length,
          source.null_bitmap_data(), source.offset() + offset));
    }
    start = end;
  }
  return builder.Finish();
}

inline arrow::Result<std::shared_ptr<arrow::ArrayData>> bindFixedVectorArray(
    const std::shared_ptr<arrow::ArrayData>& from,
    const std::shared_ptr<arrow::DataType>& to, arrow::MemoryPool* pool, uint64_t maximumBytes) {
  const auto& target = static_cast<const arrow::FixedSizeListType&>(*to);
  const auto dimension = static_cast<int64_t>(target.list_size());
  const auto bytes = target.value_type()->id() == arrow::Type::FLOAT ? sizeof(float) : sizeof(double);
  if (from->length > static_cast<int64_t>(maximumBytes / bytes) / dimension) {
    return arrow::Status::CapacityError("Original VECTOR elements exceed the logical batch grant");
  }
  const arrow::ListArray list(from);
  bool contiguous = true;
  for (int64_t row = 0; row < list.length(); ++row) {
    if (list.value_length(row) != dimension) {
      if (list.IsValid(row)) return arrow::Status::Invalid("Original VECTOR dimension differs from a non-null row");
      contiguous = false;
    }
  }
  std::shared_ptr<arrow::Array> values;
  const auto valueCount = list.length() * dimension;
  if (contiguous) {
    values = list.values()->Slice(list.length() == 0 ? 0 : list.value_offset(0), valueCount);
  } else {
    // A null parent may have zero child slots in Velox. Restore its fixed
    // number of slots without a per-run temporary Array or a second child copy.
    if (target.value_type()->id() == arrow::Type::FLOAT) {
      ARROW_ASSIGN_OR_RAISE(values, bindSparseFixedVectorValues<arrow::FloatType>(list, dimension, pool));
    } else {
      ARROW_ASSIGN_OR_RAISE(values, bindSparseFixedVectorValues<arrow::DoubleType>(list, dimension, pool));
    }
  }
  ARROW_ASSIGN_OR_RAISE(auto validity, fixedVectorValidity(*from, pool));
  ARROW_ASSIGN_OR_RAISE(auto result, arrow::FixedSizeListArray::FromArrays(
      values, to, std::move(validity), list.null_count()));
  return result->data();
}


} // namespace pangrova::columnar
