// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include "capabilities/artifact/OrderedTabularChunkWriter.h"
#include "capabilities/artifact/VerifiedTabularRangeReader.h"

namespace pangrova::lance {

// Attempt-private original input, before winner election. Accepts only
// already-logical Arrow batches; a plain physical Velox schema must not be
// re-labelled as Blob input. The caller owns the private scratch directory
// and allocator, and reclaims partial files on any failure. No provider write,
// durable receipt, or publication is implied by finish().
class LanceBlobInputSpool final {
 public:
  LanceBlobInputSpool(const std::filesystem::path& privateDirectory,
      std::shared_ptr<arrow::Schema> logicalSchema, arrow::MemoryPool* pool,
      uint64_t maximumRows, uint64_t maximumObjectBytes, uint64_t maximumTotalBytes,
      uint32_t maximumObjects, std::function<bool()> stopped);
  void append(const std::shared_ptr<arrow::RecordBatch>& logicalBatch);
  std::vector<artifact::TabularRangeFile> finish();

 private:
  void requireLive() const;
  const uint64_t maximumRows_;
  const std::function<bool()> stopped_;
  std::unique_ptr<artifact::OrderedTabularChunkWriter> writer_;
  uint64_t rows_ = 0;
  bool closed_ = false;
};

}  // namespace pangrova::lance
