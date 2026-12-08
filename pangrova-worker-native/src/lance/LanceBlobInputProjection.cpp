// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#include "lance/LanceBlobInputProjection.h"

#include "lance/LanceBlobInputLimits.h"

#include <arrow/array.h>
#include <arrow/buffer.h>
#include <arrow/type.h>
#include <arrow/util/byte_size.h>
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

// Only one representation change is required by the Lance logical whole
// object field: Velox VARBINARY exports 32-bit Arrow offsets, whereas Lance
// accepts LargeBinary. Retain the payload and validity buffers.
bool canWiden(const arrow::DataType& physical, const arrow::DataType& logical,
    bool blobData) {
  return blobData && physical.id() == arrow::Type::BINARY &&
      logical.id() == arrow::Type::LARGE_BINARY;
}

bool compatible(const arrow::Field& physical, const arrow::Field& logical,
    bool allowWiden, bool allowBlobStruct, bool topLevel) {
  if (physical.name() != logical.name() ||
      (!topLevel && physical.nullable() != logical.nullable()) ||
      !retainedMetadata(physical.metadata(), logical.metadata())) {
    return false;
  }
  const auto& from = *physical.type();
  const auto& to = *logical.type();
  if (canWiden(from, to, allowWiden)) return true;
  if (!from.Equals(to) &&
      !(allowBlobStruct && from.id() == arrow::Type::STRUCT && to.id() == arrow::Type::STRUCT)) {
    return false;
  }
  if (from.num_fields() != to.num_fields()) return false;
  for (int i = 0; i < from.num_fields(); ++i) {
    const bool blobData = allowBlobStruct && i == 0 && to.field(i)->name() == "data";
    if (!compatible(*from.field(i), *to.field(i), blobData, false, false)) return false;
  }
  return true;
}

arrow::Result<std::shared_ptr<arrow::ArrayData>> bindData(
    const std::shared_ptr<arrow::ArrayData>& from,
    const std::shared_ptr<arrow::DataType>& to, arrow::MemoryPool* pool) {
  if (from->type->Equals(to, true)) return from;
  auto result = from->Copy();
  result->type = to;
  if (from->type->id() == arrow::Type::BINARY && to->id() == arrow::Type::LARGE_BINARY) {
    // Keep the original Arrow element offset, including sliced children of a
    // struct. ValidateFull has already checked the entire referenced extent.
    const auto count = from->offset + from->length + 1;
    if (count <= 0 || count > static_cast<int64_t>(blob_input::kMaxBatchBytes / sizeof(int64_t))) {
      return arrow::Status::CapacityError("Original Blob offsets exceed the logical batch grant");
    }
    ARROW_ASSIGN_OR_RAISE(auto offsets, arrow::AllocateBuffer(count * sizeof(int64_t), pool));
    const auto* old = from->GetValues<int32_t>(1, 0);
    auto* widened = reinterpret_cast<int64_t*>(offsets->mutable_data());
    for (int64_t index = 0; index < count; ++index) {
      widened[index] = old[index];
    }
    result->buffers[1] = std::move(offsets);
    return result;
  }
  for (int i = 0; i < to->num_fields(); ++i) {
    ARROW_ASSIGN_OR_RAISE(result->child_data[i], bindData(from->child_data[i], to->field(i)->type(), pool));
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
        blobField(*logical_->field(column)), true)) {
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
