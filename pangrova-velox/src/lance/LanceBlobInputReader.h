// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include <arrow/record_batch.h>
#include <functional>
#include <memory>
#include <vector>

#include "engine/resource/VerifiedTabularRangeReader.h"

namespace pangrova::lance {

// Streaming input to the original SDK create. The caller owns the materialized
// artifact leases until this reader is consumed. Require the complete frozen
// logical Arrow schema, including table and field extension metadata; never
// reconstruct it from plain Velox physical types.
class LanceBlobInputReader final : public arrow::RecordBatchReader {
 public:
  static arrow::Result<std::shared_ptr<LanceBlobInputReader>> open(
      std::vector<resource::TabularRangeFile> inputs,
      std::shared_ptr<arrow::Schema> logicalSchema,
      uint64_t expectedRows,
      uint64_t maximumObjectBytes,
      std::shared_ptr<arrow::MemoryPool> pool,
      std::function<bool()> stopped);

  std::shared_ptr<arrow::Schema> schema() const override;
  arrow::Status ReadNext(std::shared_ptr<arrow::RecordBatch>* batch) override;

 private:
  LanceBlobInputReader(std::shared_ptr<arrow::MemoryPool> pool,
      std::unique_ptr<resource::VerifiedTabularRangeReader> reader);

  // Reader allocations borrow the Arrow memory pool. Each exported batch
  // independently retains this same allocator until its consumer releases it.
  const std::shared_ptr<arrow::MemoryPool> pool_;
  const std::unique_ptr<resource::VerifiedTabularRangeReader> reader_;
};

}  // namespace pangrova::lance
