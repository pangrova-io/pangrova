// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#include "lance/LanceBlobInputProjection.h"

#include "lance/LanceBlobInputLimits.h"

#include <arrow/array.h>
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

bool compatible(const arrow::Field& physical, const arrow::Field& logical,
    bool allowBlobDataWiden, bool allowBlobStruct, bool topLevel, bool ordinaryAncestors) {
  if (physical.name() != logical.name() ||
      (!topLevel && physical.nullable() != logical.nullable()) ||
      !retainedMetadata(physical.metadata(), logical.metadata())) {
    return false;
  }
  const auto& from = *physical.type();
  const auto& to = *logical.type();
  // Recurse through an ordinary SQL ROW using its exact field tree. An
  // extension-owned field does not gain any new representation rule; the
  // official logical Blob data child keeps its existing explicit conversion.
  const bool ordinary = ordinaryAncestors && (!logical.metadata() ||
      !logical.metadata()->Contains("ARROW:extension:name"));
  if ((ordinary || (allowBlobDataWiden && from.id() == arrow::Type::BINARY)) &&
      canWidenVariableOffsets(from, to)) return true;
  const bool structLayout = from.id() == arrow::Type::STRUCT && to.id() == arrow::Type::STRUCT;
  if (!from.Equals(to) && !(structLayout && (allowBlobStruct || ordinary))) return false;
  if (from.num_fields() != to.num_fields()) return false;
  for (int i = 0; i < from.num_fields(); ++i) {
    const bool blobData = allowBlobStruct && i == 0 && to.field(i)->name() == "data";
    if (!compatible(*from.field(i), *to.field(i), blobData, false, false,
        ordinary && structLayout)) return false;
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
    const std::shared_ptr<arrow::DataType>& to, arrow::MemoryPool* pool) {
  if (from->type->Equals(to, true)) return from;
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
  const bool structWindow = from->type->id() == arrow::Type::STRUCT;
  if (structWindow) {
    ARROW_ASSIGN_OR_RAISE(result->buffers[0], visibleValidity(*from, pool));
    result->offset = 0;
  }
  for (int i = 0; i < to->num_fields(); ++i) {
    auto child = from->child_data[i];
    if (structWindow && (from->offset != 0 || child->length != from->length)) {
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
