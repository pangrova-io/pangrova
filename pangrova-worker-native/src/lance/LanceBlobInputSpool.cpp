// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#include "lance/LanceBlobInputSpool.h"

#include "engine/resource/FileContentIdentity.h"
#include "lance/LanceBlobInputLimits.h"

#include <arrow/type.h>
#include <arrow/util/byte_size.h>

#include <array>
#include <fstream>
#include <stdexcept>
#include <utility>

namespace pangrova::lance {

LanceBlobInputSpool::LanceBlobInputSpool(const std::filesystem::path& privateDirectory,
    std::shared_ptr<arrow::Schema> logicalSchema, arrow::MemoryPool* pool,
    uint64_t maximumRows, uint64_t maximumObjectBytes, uint64_t maximumTotalBytes,
    uint32_t maximumObjects, std::function<bool()> stopped,
    std::shared_ptr<arrow::Schema> physicalSchema)
    : maximumRows_(maximumRows), stopped_(std::move(stopped)), pool_(pool) {
  if (!logicalSchema || !pool || !stopped_ || maximumRows == 0 || maximumRows > blob_input::kMaxRows ||
      maximumTotalBytes == 0 || maximumTotalBytes > blob_input::kMaxInputBytes ||
      maximumObjects == 0 || maximumObjects > blob_input::kMaxInputs ||
      logicalSchema->num_fields() == 0 || !logicalSchema->HasDistinctFieldNames()) {
    throw std::invalid_argument("Original Blob input requires a bounded task grant and an unambiguous logical schema");
  }
  requireLive();
  if (physicalSchema) {
    projection_ = std::make_unique<LanceBlobInputProjection>(std::move(physicalSchema), logicalSchema);
  }
  std::vector<int> required;
  for (int index = 0; index < logicalSchema->num_fields(); ++index) {
    if (!logicalSchema->field(index)->nullable()) required.push_back(index);
  }
  writer_ = std::make_unique<resource::OrderedTabularChunkWriter>(privateDirectory,
      std::move(logicalSchema), pool, maximumObjectBytes, maximumTotalBytes, maximumObjects,
      stopped_, std::move(required));
}

void LanceBlobInputSpool::requireLive() const {
  if (closed_ || stopped_()) throw std::runtime_error("Original Blob input is closed or cancelled");
}

void LanceBlobInputSpool::append(const std::shared_ptr<arrow::RecordBatch>& logicalBatch) {
  try {
    requireLive();
    if (!logicalBatch || logicalBatch->num_rows() <= 0 ||
        static_cast<uint64_t>(logicalBatch->num_rows()) > maximumRows_ - rows_ ||
        static_cast<uint64_t>(arrow::util::TotalBufferSize(*logicalBatch)) > blob_input::kMaxBatchBytes) {
      throw std::invalid_argument("Original Blob input exceeds its row or batch-buffer grant");
    }
    writer_->append(logicalBatch);
    rows_ += static_cast<uint64_t>(logicalBatch->num_rows());
  } catch (...) {
    closed_ = true;
    throw;
  }
}

void LanceBlobInputSpool::appendPhysical(const std::shared_ptr<arrow::RecordBatch>& physicalBatch) {
  try {
    requireLive();
    if (!projection_ || !physicalBatch || physicalBatch->num_rows() <= 0 ||
        static_cast<uint64_t>(physicalBatch->num_rows()) > maximumRows_ - rows_) {
      throw std::invalid_argument("Original Blob physical input requires its frozen schema and row grant");
    }
    auto bound = projection_->bind(physicalBatch, pool_);
    if (!bound.ok()) throw std::runtime_error(bound.status().ToString());
    append(*bound);
  } catch (...) {
    closed_ = true;
    throw;
  }
}

std::vector<resource::TabularRangeFile> LanceBlobInputSpool::finish() {
  if (closed_) throw std::runtime_error("Original Blob input is already closed");
  closed_ = true;
  if (stopped_()) throw std::runtime_error("Original Blob input cancelled");
  if (rows_ == 0) throw std::runtime_error("Original Blob input has no rows");
  const auto& chunks = writer_->finish();
  std::vector<resource::TabularRangeFile> results;
  results.reserve(chunks.size());
  std::array<char, 64 * 1024> window{};
  const auto checkpoint = [&] {
    if (stopped_()) throw std::runtime_error("Original Blob input inspection cancelled");
  };
  for (const auto& chunk : chunks) {
    std::ifstream file(chunk.path, std::ios::binary);
    auto identity = resource::inspectFileContent(file, window, checkpoint);
    if (identity.size != chunk.size_bytes) throw std::runtime_error("Original Blob input extent changed");
    results.push_back({chunk.path, identity.size, std::move(identity.sha256), chunk.row_count, 0, chunk.row_count});
  }
  checkpoint();
  return results;
}

}  // namespace pangrova::lance
