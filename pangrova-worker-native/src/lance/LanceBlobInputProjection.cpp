// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#include "lance/LanceBlobInputProjection.h"

#include "lance/LanceBlobInputLimits.h"

#include <arrow/array.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/buffer.h>
#include <arrow/type.h>
#include <arrow/util/byte_size.h>
#include <arrow/util/bitmap_ops.h>
#include <arrow/util/key_value_metadata.h>

#include <stdexcept>
#include <utility>

namespace pangrova::lance {
namespace {

bool retainedMetadata(const std::shared_ptr<const arrow::KeyValueMetadata>& physical,
    const std::shared_ptr<const arrow::KeyValueMetadata>& logical) {
  return !physical || physical->size() == 0 || (logical && physical->Equals(*logical));
}

bool blobField(const arrow::Field& field) {
  if (!field.metadata()) return false;
  auto extension = field.metadata()->Get("ARROW:extension:name");
  return extension.ok() && *extension == "lance.blob.v2";
}

// The admitted logical Utf8/LargeUtf8 and Binary/LargeBinary pairs use the
// same Velox VARCHAR and VARBINARY types. Preserve the frozen Arrow width on
// output, including the official LargeBinary Blob data child.
bool canWidenVariableOffsets(const arrow::DataType& physical, const arrow::DataType& logical) {
  return (physical.id() == arrow::Type::BINARY && logical.id() == arrow::Type::LARGE_BINARY) ||
      (physical.id() == arrow::Type::STRING && logical.id() == arrow::Type::LARGE_STRING);
}

// Velox exposes both ordinary SQL ARRAY and VECTOR as List in its Arrow
// transport. Only an explicitly frozen floating-point FixedSizeList target
// permits the ordinary VECTOR representation conversion.
bool fixedVectorLayout(const arrow::DataType& physical, const arrow::DataType& logical) {
  if (physical.id() != arrow::Type::LIST || logical.id() != arrow::Type::FIXED_SIZE_LIST) return false;
  const auto& from = static_cast<const arrow::ListType&>(physical);
  const auto& to = static_cast<const arrow::FixedSizeListType&>(logical);
  return to.list_size() > 0 &&
      (to.value_type()->id() == arrow::Type::FLOAT || to.value_type()->id() == arrow::Type::DOUBLE) &&
      from.value_type()->Equals(to.value_type()) &&
      from.value_field()->name() == to.value_field()->name() &&
      from.value_field()->nullable() == to.value_field()->nullable() &&
      retainedMetadata(from.value_field()->metadata(), to.value_field()->metadata());
}

// Only branches with a real fixed-vector representation change need
// parent visibility propagated before validating the child's dimensions.
bool containsFixedVectorBinding(const arrow::DataType& physical, const arrow::DataType& logical) {
  if (fixedVectorLayout(physical, logical)) return true;
  if (physical.Equals(logical, true) || physical.num_fields() != logical.num_fields()) return false;
  for (int index = 0; index < physical.num_fields(); ++index) {
    if (containsFixedVectorBinding(*physical.field(index)->type(), *logical.field(index)->type())) return true;
  }
  return false;
}

// A repeated field may change only the representation of its existing
// children, never its own offset width, map key ordering or container kind.
bool sameRepeatedLayout(const arrow::DataType& physical, const arrow::DataType& logical) {
  if (physical.id() != logical.id()) return false;
  switch (physical.id()) {
    case arrow::Type::LIST:
    case arrow::Type::LARGE_LIST:
      return true;
    case arrow::Type::MAP:
      return static_cast<const arrow::MapType&>(physical).keys_sorted() ==
          static_cast<const arrow::MapType&>(logical).keys_sorted();
    default:
      return false;
  }
}

bool compatible(const arrow::Field& physical, const arrow::Field& logical,
    bool allowBlobDataWiden, bool allowBlobStruct, bool topLevel, bool ordinaryAncestors) {
  if (physical.name() != logical.name() ||
      (!topLevel && physical.nullable() != logical.nullable()) ||
      !retainedMetadata(physical.metadata(), logical.metadata())) {
    return false;
  }
  const auto& from = *physical.type();
  const auto& to = *logical.type();
  // Recurse through ordinary SQL containers using their exact field tree. An
  // extension-owned field does not gain any new representation rule; the
  // official logical Blob data child keeps its existing explicit conversion.
  const bool ordinary = ordinaryAncestors && (!logical.metadata() ||
      !logical.metadata()->Contains("ARROW:extension:name"));
  if ((ordinary || (allowBlobDataWiden && from.id() == arrow::Type::BINARY)) &&
      canWidenVariableOffsets(from, to)) return true;
  if (ordinary && fixedVectorLayout(from, to)) return true;
  const bool structLayout = from.id() == arrow::Type::STRUCT && to.id() == arrow::Type::STRUCT;
  const bool ordinaryContainer = ordinary && (structLayout || sameRepeatedLayout(from, to));
  if (!from.Equals(to) && !(structLayout && allowBlobStruct) && !ordinaryContainer) return false;
  if (from.num_fields() != to.num_fields()) return false;
  for (int i = 0; i < from.num_fields(); ++i) {
    const bool blobData = allowBlobStruct && i == 0 && to.field(i)->name() == "data";
    if (!compatible(*from.field(i), *to.field(i), blobData, false, false,
        ordinaryContainer)) return false;
  }
  return true;
}

// A changed Struct/Blob offset buffer is rebased to the visible row window.
// Validity may share a byte-aligned slice or copy just its unaligned bits.
arrow::Result<std::shared_ptr<arrow::Buffer>> visibleValidity(
    const arrow::ArrayData& from, arrow::MemoryPool* pool) {
  const auto& bitmap = from.buffers.at(0);
  if (!bitmap || from.offset == 0) return bitmap;
  if (from.offset % 8 == 0) {
    return arrow::SliceBuffer(bitmap, from.offset / 8, (from.length + 7) / 8);
  }
  return arrow::internal::CopyBitmap(pool, bitmap->data(), from.offset, from.length);
}

arrow::Result<std::shared_ptr<arrow::ArrayData>> bindData(
    const std::shared_ptr<arrow::ArrayData>& from,
    const std::shared_ptr<arrow::DataType>& to, arrow::MemoryPool* pool);

// Retain only the visible child interval when restoring an ordinary List or
// Map's existing logical child representation. The parent offset width stays
// unchanged and no payload data are copied beyond required validity bits.
template <typename Offset>
arrow::Status bindRepeatedWindow(const std::shared_ptr<arrow::ArrayData>& from,
    arrow::ArrayData& output, const std::shared_ptr<arrow::DataType>& to, arrow::MemoryPool* pool) {
  constexpr int64_t width = sizeof(Offset);
  if (from->length >= static_cast<int64_t>(blob_input::kMaxBatchBytes / width)) {
    return arrow::Status::CapacityError("Original repeated offsets exceed the logical batch grant");
  }
  const int64_t bytes = (from->length + 1) * width;
  const auto* original = from->GetValues<Offset>(1);
  const auto begin = original[0];
  const auto end = original[from->length];
  if (begin == 0) {
    if (from->offset != 0 || from->buffers.at(1)->size() != bytes) {
      output.buffers[1] = arrow::SliceBuffer(from->buffers.at(1), from->offset * width, bytes);
    }
  } else {
    ARROW_ASSIGN_OR_RAISE(auto offsets, arrow::AllocateBuffer(bytes, pool));
    auto* values = reinterpret_cast<Offset*>(offsets->mutable_data());
    for (int64_t row = 0; row <= from->length; ++row) values[row] = original[row] - begin;
    output.buffers[1] = std::move(offsets);
  }
  ARROW_ASSIGN_OR_RAISE(output.buffers[0], visibleValidity(*from, pool));
  output.offset = 0;
  auto child = from->child_data.at(0)->Slice(begin, end - begin);
  ARROW_ASSIGN_OR_RAISE(output.child_data.at(0), bindData(child, to->field(0)->type(), pool));
  return arrow::Status::OK();
}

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

arrow::Result<std::shared_ptr<arrow::ArrayData>> bindFixedVector(
    const std::shared_ptr<arrow::ArrayData>& from,
    const std::shared_ptr<arrow::DataType>& to, arrow::MemoryPool* pool) {
  const auto& target = static_cast<const arrow::FixedSizeListType&>(*to);
  const auto dimension = static_cast<int64_t>(target.list_size());
  const auto bytes = target.value_type()->id() == arrow::Type::FLOAT ? sizeof(float) : sizeof(double);
  if (from->length > static_cast<int64_t>(blob_input::kMaxBatchBytes / bytes) / dimension) {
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
  ARROW_ASSIGN_OR_RAISE(auto validity, visibleValidity(*from, pool));
  ARROW_ASSIGN_OR_RAISE(auto result, arrow::FixedSizeListArray::FromArrays(
      values, to, std::move(validity), list.null_count()));
  return result->data();
}

arrow::Result<std::shared_ptr<arrow::ArrayData>> bindData(
    const std::shared_ptr<arrow::ArrayData>& from,
    const std::shared_ptr<arrow::DataType>& to, arrow::MemoryPool* pool) {
  if (from->type->Equals(to, true)) return from;
  if (fixedVectorLayout(*from->type, *to)) return bindFixedVector(from, to, pool);
  auto result = from->Copy();
  result->type = to;
  if (canWidenVariableOffsets(*from->type, *to)) {
    // Widen only visible offsets, rebasing them against a zero-copy slice
    // of the original payload. IPC writers then receive a normal zero-offset
    // array, including for a slice far into a struct.
    const auto count = from->length + 1;
    if (count <= 0 || count > static_cast<int64_t>(blob_input::kMaxBatchBytes / sizeof(int64_t))) {
      return arrow::Status::CapacityError("Original variable offsets exceed the logical batch grant");
    }
    ARROW_ASSIGN_OR_RAISE(auto offsets, arrow::AllocateBuffer(count * sizeof(int64_t), pool));
    const auto* old = from->GetValues<int32_t>(1, 0);
    auto* widened = reinterpret_cast<int64_t*>(offsets->mutable_data());
    const auto begin = old[from->offset];
    const auto end = old[from->offset + from->length];
    for (int64_t index = 0; index < count; ++index) {
      widened[index] = old[from->offset + index] - begin;
    }
    const auto& payload = from->buffers[2];
    if (payload && (begin != 0 || end != payload->size())) {
      result->buffers[2] = arrow::SliceBuffer(payload, begin, end - begin);
    }
    ARROW_ASSIGN_OR_RAISE(result->buffers[0], visibleValidity(*from, pool));
    result->buffers[1] = std::move(offsets);
    result->offset = 0;
    return result;
  }
  if (sameRepeatedLayout(*from->type, *to)) {
    if (from->length == 0 && !from->buffers.at(1)) {
      ARROW_ASSIGN_OR_RAISE(auto empty, arrow::MakeArrayOfNull(to, 0, pool));
      return empty->data();
    }
    if (from->type->id() == arrow::Type::LARGE_LIST) {
      ARROW_RETURN_NOT_OK(bindRepeatedWindow<int64_t>(from, *result, to, pool));
    } else {
      ARROW_RETURN_NOT_OK(bindRepeatedWindow<int32_t>(from, *result, to, pool));
    }
    return result;
  }
  const bool structWindow = from->type->id() == arrow::Type::STRUCT;
  if (structWindow) {
    ARROW_ASSIGN_OR_RAISE(result->buffers[0], visibleValidity(*from, pool));
    result->offset = 0;
  }
  // Arrow permits an ordinary Struct's child slots to be physically valid
  // even for a NULL parent. In particular Velox's variable LIST may have
  // zero child slots there, although the frozen logical VECTOR has a fixed
  // dimension. Use Arrow's own parent/child validity composition on changed
  // vector subtrees. Visible rows still pass the same exact dimension checks.
  std::shared_ptr<arrow::StructArray> nullableStruct;
  if (structWindow && from->GetNullCount() != 0) {
    nullableStruct = std::make_shared<arrow::StructArray>(from);
  }
  for (int i = 0; i < to->num_fields(); ++i) {
    auto child = from->child_data[i];
    if (nullableStruct && containsFixedVectorBinding(*child->type, *to->field(i)->type())) {
      ARROW_ASSIGN_OR_RAISE(auto visible, nullableStruct->GetFlattenedField(i, pool));
      child = visible->data();
    } else if (structWindow && (from->offset != 0 || child->length != from->length)) {
      child = child->Slice(from->offset, from->length);
    }
    ARROW_ASSIGN_OR_RAISE(result->child_data[i], bindData(child, to->field(i)->type(), pool));
  }
  return result;
}

}  // namespace

LanceBlobInputProjection::LanceBlobInputProjection(std::shared_ptr<arrow::Schema> physical,
    std::shared_ptr<arrow::Schema> logical)
    : physical_(std::move(physical)), logical_(std::move(logical)) {
  if (!physical_ || !logical_ || physical_->num_fields() != logical_->num_fields() ||
      !retainedMetadata(physical_->metadata(), logical_->metadata())) {
    throw std::invalid_argument("Original Blob physical and logical schema must be frozen together");
  }
  for (int column = 0; column < logical_->num_fields(); ++column) {
    if (!compatible(*physical_->field(column), *logical_->field(column), false,
        blobField(*logical_->field(column)), true, true)) {
      throw std::invalid_argument("Original Blob input requires the matching logical column layout");
    }
  }
}

arrow::Result<std::shared_ptr<arrow::RecordBatch>> LanceBlobInputProjection::bind(
    const std::shared_ptr<arrow::RecordBatch>& physicalBatch, arrow::MemoryPool* pool) const {
  if (!physicalBatch || !pool || !physicalBatch->schema()->Equals(*physical_, true) ||
      physicalBatch->num_rows() <= 0 ||
      static_cast<uint64_t>(physicalBatch->num_rows()) > blob_input::kMaxRows ||
      static_cast<uint64_t>(arrow::util::TotalBufferSize(*physicalBatch)) > blob_input::kMaxBatchBytes) {
    return arrow::Status::Invalid("Original Blob batch differs from its frozen physical input");
  }
  ARROW_RETURN_NOT_OK(physicalBatch->ValidateFull());
  std::vector<std::shared_ptr<arrow::Array>> columns;
  columns.reserve(logical_->num_fields());
  for (int column = 0; column < logical_->num_fields(); ++column) {
    const auto& input = physicalBatch->column(column);
    if (!logical_->field(column)->nullable() && input->null_count() != 0) {
      return arrow::Status::Invalid("Original Blob input contains null in a required logical column");
    }
    ARROW_ASSIGN_OR_RAISE(auto data, bindData(input->data(), logical_->field(column)->type(), pool));
    columns.push_back(arrow::MakeArray(std::move(data)));
  }
  auto output = arrow::RecordBatch::Make(logical_, physicalBatch->num_rows(), std::move(columns));
  if (static_cast<uint64_t>(arrow::util::TotalBufferSize(*output)) > blob_input::kMaxBatchBytes) {
    return arrow::Status::CapacityError("Original Blob logical batch exceeds its buffer grant");
  }
  ARROW_RETURN_NOT_OK(output->ValidateFull());
  return output;
}

}  // namespace pangrova::lance
