// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include <arrow/array.h>
#include <arrow/builder.h>
#include <arrow/type.h>

#include <cstdint>
#include <memory>
#include <utility>

namespace pangrova::columnar {
namespace detail {

template <typename IndexArray>
arrow::Status appendDictionaryIndices(const arrow::Array& source, arrow::Int32Builder& target) {
  const auto& input = static_cast<const IndexArray&>(source);
  for (int64_t row = 0; row < input.length(); ++row) {
    if (input.IsNull(row)) {
      target.UnsafeAppendNull();
    } else {
      const auto value = input.Value(row);
      if (!std::in_range<int32_t>(value)) {
        return arrow::Status::CapacityError("Dictionary index exceeds the Native int32 domain");
      }
      target.UnsafeAppend(static_cast<int32_t>(value));
    }
  }
  return arrow::Status::OK();
}

}  // namespace detail

// Velox imports int32 dictionary indices. Use the official Arrow core builder
// rather than changing the pinned build's disabled Arrow Compute dependency.
// The underlying dictionary values remain untouched.
inline arrow::Result<std::shared_ptr<arrow::Int32Array>> dictionaryIndices32(
    const arrow::Array& source, arrow::MemoryPool* pool) {
  arrow::Int32Builder target(pool);
  ARROW_RETURN_NOT_OK(target.Reserve(source.length()));
  switch (source.type_id()) {
    case arrow::Type::INT8:
      ARROW_RETURN_NOT_OK(detail::appendDictionaryIndices<arrow::Int8Array>(source, target));
      break;
    case arrow::Type::UINT8:
      ARROW_RETURN_NOT_OK(detail::appendDictionaryIndices<arrow::UInt8Array>(source, target));
      break;
    case arrow::Type::INT16:
      ARROW_RETURN_NOT_OK(detail::appendDictionaryIndices<arrow::Int16Array>(source, target));
      break;
    case arrow::Type::UINT16:
      ARROW_RETURN_NOT_OK(detail::appendDictionaryIndices<arrow::UInt16Array>(source, target));
      break;
    case arrow::Type::INT32:
      ARROW_RETURN_NOT_OK(detail::appendDictionaryIndices<arrow::Int32Array>(source, target));
      break;
    case arrow::Type::UINT32:
      ARROW_RETURN_NOT_OK(detail::appendDictionaryIndices<arrow::UInt32Array>(source, target));
      break;
    case arrow::Type::INT64:
      ARROW_RETURN_NOT_OK(detail::appendDictionaryIndices<arrow::Int64Array>(source, target));
      break;
    case arrow::Type::UINT64:
      ARROW_RETURN_NOT_OK(detail::appendDictionaryIndices<arrow::UInt64Array>(source, target));
      break;
    default:
      return arrow::Status::TypeError("Dictionary indices require an Arrow integer type");
  }
  ARROW_ASSIGN_OR_RAISE(auto values, target.Finish());
  return std::static_pointer_cast<arrow::Int32Array>(std::move(values));
}

}  // namespace pangrova::columnar
