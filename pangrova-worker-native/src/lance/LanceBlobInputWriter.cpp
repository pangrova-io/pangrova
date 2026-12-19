// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#include "lance/LanceBlobInputWriter.h"

#include "engine/memory/ColumnarMemoryPool.h"
#include "engine/velox/serde/CanonicalArrowBatchBridge.h"
#include "engine/velox/serde/CanonicalArrowSchema.h"
#include "velox/vector/LazyVector.h"
#include "velox/vector/SelectivityVector.h"

#include <arrow/array.h>
#include <arrow/type.h>

#include <algorithm>
#include <stdexcept>

#include "pangrova/protocol/v2/task.pb.h"
#include <utility>

namespace pangrova::lance {

LanceBlobInputWriter::LanceBlobInputWriter(
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
    facebook::velox::RowTypePtr planOutput, const LanceBlobInputSchema& allocation,
    LanceBlobInputWriterConfig config, const protocol::v2::OriginalArrowInputAllocation& input)
    : pool_(std::move(pool)), plan_output_(std::move(planOutput)), allocation_(allocation),
      media_column_(LanceBlobInputProjection::managedColumn(*allocation.schema())),
      retained_(input.has_retained_media()) {
  if (retained_ && (input.maximum_rows() != 1 ||
      input.retained_media().destination_column() != allocation.schema()->field(media_column_)->name())) {
    throw std::invalid_argument("Retained Blob placeholder differs from its single admitted destination");
  }
  if (!pool_ || !plan_output_ ||
      plan_output_->size() != static_cast<size_t>(allocation.schema()->num_fields())) {
    throw std::invalid_argument("Original Blob input requires the task pool and its allocated output");
  }
  // A plan may use synthetic top-level names. Resolve them once against the
  // original connector allocation, preserving the actual nested physical types.
  auto namedOutput = facebook::velox::ROW(allocation.schema()->field_names(), plan_output_->children());
  auto empty = std::dynamic_pointer_cast<facebook::velox::RowVector>(
      facebook::velox::BaseVector::create(namedOutput, 0, pool_.get()));
  velox::validateArrowExportTypes(empty);
  named_physical_schema_ = velox::exportArrowRecordBatch(empty, pool_.get())->schema();
  arrow_pool_ = std::make_shared<memory::ColumnarMemoryPool>(pool_);
  spool_ = std::make_unique<LanceBlobInputSpool>(std::move(config.privateDirectory),
      allocation.schema(), arrow_pool_.get(), config.maximumRows, config.maximumObjectBytes,
      config.maximumTotalBytes, config.maximumObjects, std::move(config.stopped), named_physical_schema_);
}

std::unique_ptr<LanceBlobInputWriter> LanceBlobInputWriter::fromAllocation(
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
    facebook::velox::RowTypePtr planOutput,
    const protocol::v2::OriginalArrowInputAllocation& input,
    const protocol::v2::LanceWriteBinding& original,
    LanceBlobInputWriterConfig grants) {
  using namespace protocol::v2;
  const bool create = original.operation() == LANCE_WRITE_OPERATION_CREATE &&
      original.expected_read_version() == 0 && !original.has_base_snapshot();
  const bool append = original.operation() == LANCE_WRITE_OPERATION_APPEND &&
      original.expected_read_version() > 0 && original.has_base_snapshot() &&
      original.base_snapshot().version() == original.expected_read_version() &&
      original.base_snapshot().dataset_uri() == original.dataset_uri() &&
      original.base_snapshot().catalog().SerializeAsString() == original.catalog().SerializeAsString() &&
      original.base_snapshot().physical_schema_sha256().SerializeAsString() ==
          original.schema_fence_sha256().SerializeAsString();
  if (!pool || (!create && !append) || original.write_id().empty() ||
      input.write_id() != original.write_id() || original.generation().empty() ||
      input.generation() != original.generation() ||
      input.dataset_schema_fence_sha256().SerializeAsString() != original.schema_fence_sha256().SerializeAsString() ||
      original.schema_fence_sha256().algorithm() != Checksum::ALGORITHM_SHA256 ||
      original.schema_fence_sha256().digest().size() != 32 ||
      input.logical_schema_sha256().algorithm() != Checksum::ALGORITHM_SHA256 ||
      input.logical_schema_sha256().digest().size() != 32 ||
      input.write_column_names_size() != original.write_column_names_size() ||
      !std::equal(input.write_column_names().begin(), input.write_column_names().end(),
          original.write_column_names().begin()) ||
      input.maximum_rows() == 0 || input.maximum_rows() > grants.maximumRows ||
      input.maximum_object_bytes() == 0 || input.maximum_object_bytes() > grants.maximumObjectBytes ||
      input.maximum_total_bytes() == 0 || input.maximum_total_bytes() > grants.maximumTotalBytes ||
      input.maximum_object_bytes() > input.maximum_total_bytes() ||
      input.maximum_objects() == 0 || input.maximum_objects() > grants.maximumObjects) {
    throw std::invalid_argument("Original Blob input differs from its original write or local task grant");
  }
  auto schemaPool = std::make_shared<memory::ColumnarMemoryPool>(pool);
  auto allocation = LanceBlobInputSchema::fromAllocation(input.logical_schema_ipc(),
      input.logical_schema_sha256().digest(), schemaPool.get());
  const auto names = allocation.schema()->field_names();
  if (names.size() != static_cast<size_t>(input.write_column_names_size()) ||
      !std::equal(names.begin(), names.end(), input.write_column_names().begin())) {
    throw std::invalid_argument("Original Blob logical schema differs from allocated column order");
  }
  grants.maximumRows = input.maximum_rows();
  grants.maximumObjectBytes = input.maximum_object_bytes();
  grants.maximumTotalBytes = input.maximum_total_bytes();
  grants.maximumObjects = input.maximum_objects();
  return std::make_unique<LanceBlobInputWriter>(
      std::move(pool), std::move(planOutput), allocation, std::move(grants), input);
}

LanceBlobInputWriter::~LanceBlobInputWriter() = default;

void LanceBlobInputWriter::writeBatch(const facebook::velox::RowVectorPtr& batch) {
  if (closed_) throw std::logic_error("Original Blob input writer is closed");
  if (!batch || batch->size() == 0) return;
  try {
    if (!batch->type()->equivalent(*plan_output_)) {
      throw std::invalid_argument("Original Blob input batch differs from the task plan");
    }
    facebook::velox::LazyVector::ensureLoadedRows(
        batch, facebook::velox::SelectivityVector(batch->size()));
    velox::validateArrowExportTypes(batch);
    auto physical = velox::exportArrowRecordBatch(batch, pool_.get());
    auto named = velox::bindCanonicalArrowSchema(physical, named_physical_schema_);
    // Reject malformed values before the attempt can return a closed input or request remote storage.
    // Only an independently bound retained cell may use the non-null (NULL, NULL) placeholder.
    auto media = std::dynamic_pointer_cast<arrow::StructArray>(named->column(media_column_));
    if (!media || media->num_fields() != 2 || !media->Validate().ok()) {
      throw std::invalid_argument("Invalid managed Blob input structure");
    }
    const auto& data = media->field(0);
    const auto& uri = media->field(1);
    for (int64_t row = 0; row < media->length(); ++row) {
      if (media->IsNull(row)) {
        if (retained_) throw std::invalid_argument("Retained Blob input requires a present placeholder");
        continue;
      }
      if (!uri->IsNull(row) || data->IsNull(row) != retained_) {
        throw std::invalid_argument("Managed Blob input differs from its admitted byte or retained source");
      }
    }
    spool_->appendPhysical(named);
  } catch (...) {
    closed_ = true;
    throw;
  }
}

std::vector<resource::TabularRangeFile> LanceBlobInputWriter::finish() {
  if (closed_) throw std::logic_error("Original Blob input writer is closed");
  closed_ = true;
  return spool_->finish();
}

}  // namespace pangrova::lance
