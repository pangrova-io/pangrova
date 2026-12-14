// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include "engine/columnar/FixedVectorArrayProjection.h"
#include "engine/columnar/StorageLogicalTypeContract.h"
#include "pangrova/protocol/v2/task.pb.h"
#include <arrow/record_batch.h>
#include <arrow/util/byte_size.h>
#include <optional>
#include <stdexcept>
#include <vector>

namespace pangrova::lance {

// The ordinary writer and the metadata-only observation use the same exact
// frozen declaration. A physical LIST alone never grants VECTOR semantics.
class LanceOrdinaryVectorProjection final {
 public:
  using Column = protocol::v2::OrdinaryDatasetVectorColumn;
  using Declarations = std::vector<Column>;

  explicit LanceOrdinaryVectorProjection(std::shared_ptr<arrow::Schema> physical, Declarations columns)
      : physical_(std::move(physical)), columns_(std::move(columns)) {
    if (!physical_ || columns_.empty()) throw std::invalid_argument("Ordinary VECTOR schema requires its declaration");
    auto fields = physical_->fields();
    auto storageFields = fields;
    std::optional<uint32_t> previous;
    for (const auto& column : columns_) {
      const uint32_t index = column.column_ordinal();
      if (!column.has_type() || index >= fields.size() || (previous && index <= *previous)) {
        throw std::invalid_argument("Ordinary VECTOR columns differ from their ordered allocation");
      }
      previous = index;
      const auto dimension = capability::requireStorageVectorDimension(column.type());
      const auto& field = fields[index];
      if (field->type()->id() != arrow::Type::LIST && field->type()->id() != arrow::Type::FIXED_SIZE_LIST) {
        throw std::invalid_argument("Ordinary VECTOR requires its actual physical list column");
      }
      const auto& from = static_cast<const arrow::BaseListType&>(*field->type());
      const auto& list = column.type().substrait_type().list();
      const auto& child = list.type();
      const auto expected = child.has_fp32() ? arrow::float32() : arrow::float64();
      if (!from.value_type()->Equals(expected) || (field->type()->id() == arrow::Type::FIXED_SIZE_LIST &&
          static_cast<const arrow::FixedSizeListType&>(from).list_size() != static_cast<int32_t>(dimension))) {
        throw std::invalid_argument("Ordinary VECTOR physical element or dimension differs from its declaration");
      }
      const auto childNullable = (child.has_fp32() ? child.fp32().nullability() : child.fp64().nullability())
          == substrait::Type_Nullability_NULLABILITY_NULLABLE;
      auto valueField = from.value_field()->WithNullable(childNullable);
      auto target = field->WithType(arrow::fixed_size_list(valueField, static_cast<int32_t>(dimension)))
          ->WithNullable(list.nullability() == substrait::Type_Nullability_NULLABILITY_NULLABLE);
      capability::validateStorageLogicalType(column.type(), *target);
      // Lance 15 persists primitive fixed-size lists as (element type, dimension).
      // Reopening reconstructs a nullable "item" child, independently of the input
      // name and constraints. Use that layout for both the physical fence and file.
      storageFields[index] = target->WithType(arrow::fixed_size_list(
          arrow::field("item", expected, true), static_cast<int32_t>(dimension)));
      fields[index] = std::move(target);
    }
    logical_ = arrow::schema(std::move(fields), physical_->metadata());
    storage_ = arrow::schema(std::move(storageFields), physical_->metadata());
  }

  const std::shared_ptr<arrow::Schema>& schema() const noexcept { return logical_; }

  const std::shared_ptr<arrow::Schema>& storageSchema() const noexcept { return storage_; }

  arrow::Result<std::shared_ptr<arrow::RecordBatch>> bind(
      const std::shared_ptr<arrow::RecordBatch>& physical, arrow::MemoryPool* pool, uint64_t maximumBytes) const {
    if (!pool || !physical || maximumBytes == 0 || !physical->schema()->Equals(*physical_, true) ||
        static_cast<uint64_t>(arrow::util::TotalBufferSize(*physical)) > maximumBytes) {
      return arrow::Status::Invalid("Ordinary VECTOR batch differs from its original physical schema or grant");
    }
    ARROW_RETURN_NOT_OK(physical->ValidateFull());
    auto arrays = physical->columns();
    for (const auto& column : columns_) {
      const auto index = column.column_ordinal();
      const auto& target = logical_->field(index)->type();
      if (arrays[index]->type_id() == arrow::Type::LIST) {
        ARROW_ASSIGN_OR_RAISE(auto data, columnar::bindFixedVectorArray(arrays[index]->data(), target, pool, maximumBytes));
        arrays[index] = arrow::MakeArray(std::move(data));
      } else {
        auto data = arrays[index]->data()->Copy();
        data->type = target;
        arrays[index] = arrow::MakeArray(std::move(data));
      }
      capability::validateVectorResultArray(column.type(), *arrays[index]);
    }
    auto batch = arrow::RecordBatch::Make(logical_, physical->num_rows(), std::move(arrays));
    if (static_cast<uint64_t>(arrow::util::TotalBufferSize(*batch)) > maximumBytes) {
      return arrow::Status::CapacityError("Ordinary VECTOR batch exceeds the original Native memory grant");
    }
    ARROW_RETURN_NOT_OK(batch->ValidateFull());
    return batch;
  }

  arrow::Result<std::shared_ptr<arrow::RecordBatch>> bindStorage(
      const std::shared_ptr<arrow::RecordBatch>& physical, arrow::MemoryPool* pool, uint64_t maximumBytes) const {
    // Validate all visible elements against the declared nullability before
    // rebinding only the SDK container metadata. The buffers remain task-owned.
    ARROW_ASSIGN_OR_RAISE(auto checked, bind(physical, pool, maximumBytes));
    auto arrays = checked->columns();
    for (const auto& column : columns_) {
      const auto index = column.column_ordinal();
      auto data = arrays[index]->data()->Copy();
      data->type = storage_->field(index)->type();
      arrays[index] = arrow::MakeArray(std::move(data));
    }
    auto batch = arrow::RecordBatch::Make(storage_, checked->num_rows(), std::move(arrays));
    ARROW_RETURN_NOT_OK(batch->ValidateFull());
    return batch;
  }

 private:
  std::shared_ptr<arrow::Schema> storage_;
  std::shared_ptr<arrow::Schema> physical_;
  Declarations columns_;
  std::shared_ptr<arrow::Schema> logical_;
};

} // namespace pangrova::lance
