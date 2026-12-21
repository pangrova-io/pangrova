// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#include "lance/LanceBlobInputReader.h"
#include "lance/LanceBlobInputLimits.h"
#include "engine/memory/ArrowBufferOwnership.h"

#include <arrow/memory_pool.h>
#include <arrow/type.h>

namespace pangrova::lance {
namespace {
constexpr int64_t kRowsPerBatch = 64;
}

LanceBlobInputReader::LanceBlobInputReader(std::shared_ptr<arrow::MemoryPool> pool,
    std::unique_ptr<resource::VerifiedTabularRangeReader> reader)
    : pool_(std::move(pool)), reader_(std::move(reader)) {}

arrow::Result<std::shared_ptr<LanceBlobInputReader>> LanceBlobInputReader::open(
    std::vector<resource::TabularRangeFile> inputs,
    std::shared_ptr<arrow::Schema> logicalSchema,
    uint64_t expectedRows,
    uint64_t maximumObjectBytes,
    std::shared_ptr<arrow::MemoryPool> pool,
    std::function<bool()> stopped) {
  if (!pool || !logicalSchema || inputs.empty() || inputs.size() > blob_input::kMaxInputs ||
      expectedRows == 0 || expectedRows > blob_input::kMaxRows ||
      maximumObjectBytes == 0 || maximumObjectBytes > blob_input::kMaxInputBytes ||
      !stopped) {
    return arrow::Status::Invalid("Managed Blob requires an admitted bounded original Arrow input");
  }
  for (const auto& input : inputs) {
    if (input.start_row != 0 || input.stop_row != input.row_count || input.row_count == 0) {
      return arrow::Status::Invalid("Managed Blob consumes each original winner exactly in full");
    }
  }
  // No projection, renaming or schema metadata rewrite. SDK remains the
  // authority interpreting the official Lance logical schema and its policy.
  auto columns = logicalSchema->field_names();
  std::vector<int> required;
  for (int index = 0; index < logicalSchema->num_fields(); ++index) {
    if (!logicalSchema->field(index)->nullable()) required.push_back(index);
  }
  ARROW_ASSIGN_OR_RAISE(auto reader, resource::VerifiedTabularRangeReader::open(
      std::move(inputs), std::move(logicalSchema), std::move(columns), expectedRows,
      maximumObjectBytes, blob_input::kMaxBatchBytes, pool.get(), std::move(stopped), std::move(required)));
  return std::shared_ptr<LanceBlobInputReader>(new LanceBlobInputReader(std::move(pool), std::move(reader)));
}

std::shared_ptr<arrow::Schema> LanceBlobInputReader::schema() const {
  return reader_->schema();
}

arrow::Status LanceBlobInputReader::ReadNext(std::shared_ptr<arrow::RecordBatch>* batch) {
  ARROW_ASSIGN_OR_RAISE(auto next, reader_->next(kRowsPerBatch));
  // Arrow C Stream consumers own each batch independently of the read cursor.
  // Retain the original task allocator recursively without copying media.
  *batch = next ? memory::retainArrowBatch(next, pool_) : nullptr;
  return arrow::Status::OK();
}

}  // namespace pangrova::lance
