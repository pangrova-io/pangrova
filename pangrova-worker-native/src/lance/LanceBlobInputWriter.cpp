// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#include "lance/LanceBlobInputWriter.h"

#include "engine/memory/ColumnarMemoryPool.h"
#include "engine/velox/serde/CanonicalArrowBatchBridge.h"
#include "velox/vector/LazyVector.h"
#include "velox/vector/SelectivityVector.h"

#include <arrow/type.h>

#include <stdexcept>
#include <utility>

namespace pangrova::lance {

LanceBlobInputWriter::LanceBlobInputWriter(
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
    facebook::velox::RowTypePtr planOutput, const LanceBlobInputSchema& allocation,
    LanceBlobInputWriterConfig config)
    : pool_(std::move(pool)), plan_output_(std::move(planOutput)) {
  if (!pool_ || !plan_output_ ||
      plan_output_->size() != static_cast<size_t>(allocation.schema()->num_fields())) {
    throw std::invalid_argument("Original Blob input requires the task pool and its allocated output");
  }
  // A plan may use synthetic top-level names. Resolve them once against the
  // original connector allocation, preserving the actual nested physical types.
  logical_output_ = facebook::velox::ROW(allocation.schema()->field_names(), plan_output_->children());
  auto empty = std::dynamic_pointer_cast<facebook::velox::RowVector>(
      facebook::velox::BaseVector::create(logical_output_, 0, pool_.get()));
  velox::validateArrowExportTypes(empty);
  const auto physical = velox::exportArrowRecordBatch(empty, pool_.get())->schema();
  arrow_pool_ = std::make_shared<memory::ColumnarMemoryPool>(pool_);
  spool_ = std::make_unique<LanceBlobInputSpool>(std::move(config.privateDirectory),
      allocation.schema(), arrow_pool_.get(), config.maximumRows, config.maximumObjectBytes,
      config.maximumTotalBytes, config.maximumObjects, std::move(config.stopped), physical);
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
    auto named = std::make_shared<facebook::velox::RowVector>(pool_.get(),
        logical_output_, batch->nulls(), batch->size(), batch->children());
    velox::validateArrowExportTypes(named);
    spool_->appendPhysical(velox::exportArrowRecordBatch(named, pool_.get()));
  } catch (...) {
    closed_ = true;
    throw;
  }
}

std::vector<artifact::TabularRangeFile> LanceBlobInputWriter::finish() {
  if (closed_) throw std::logic_error("Original Blob input writer is closed");
  closed_ = true;
  return spool_->finish();
}

}  // namespace pangrova::lance
