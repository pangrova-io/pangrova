// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include "lance/LanceBlobInputSchema.h"
#include "lance/LanceBlobInputSpool.h"
#include "pangrova/protocol/v2/task.pb.h"

#include "velox/type/Type.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::memory { class MemoryPool; }
namespace pangrova::memory { class ColumnarMemoryPool; }

namespace pangrova::lance {

struct LanceBlobInputWriterConfig {
  std::filesystem::path privateDirectory;
  uint64_t maximumRows;
  uint64_t maximumObjectBytes;
  uint64_t maximumTotalBytes;
  uint32_t maximumObjects;
  std::function<bool()> stopped;
  std::string retainedFilePath{};
};

// Actual Native columnar producer for one attempt-private original input.
// Lives until all task-owned writes have joined; the owner controls scratch
// cleanup and the durable winner election. This writer cannot publish a
// Dataset or a retained object receipt.
class LanceBlobInputWriter final {
 public:
  LanceBlobInputWriter(std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
      facebook::velox::RowTypePtr planOutput, const LanceBlobInputSchema& allocation,
      LanceBlobInputWriterConfig config, const protocol::v2::OriginalArrowInputAllocation& input);
  // The owning connector allocation and the private metadata companion are
  // received together by an admitted Worker host. Local task grants are
  // independently supplied and are never raised by the metadata companion.
  static std::unique_ptr<LanceBlobInputWriter> fromAllocation(
      std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
      facebook::velox::RowTypePtr planOutput,
      const protocol::v2::OriginalArrowInputAllocation& input,
      const protocol::v2::LanceWriteBinding& original,
      LanceBlobInputWriterConfig localGrants);
  ~LanceBlobInputWriter();
  const LanceBlobInputSchema& allocation() const { return allocation_; }

  void writeBatch(const facebook::velox::RowVectorPtr& batch);
  std::vector<resource::TabularRangeFile> finish();

 private:
  const std::shared_ptr<facebook::velox::memory::MemoryPool> pool_;
  const facebook::velox::RowTypePtr plan_output_;
  const LanceBlobInputSchema allocation_;
  const int media_column_;
  const bool retained_;
  const std::string retained_file_path_;
  const std::string retained_file_sha256_;
  const uint64_t retained_file_bytes_;
  const std::function<bool()> stopped_;
  bool file_consumed_ = false;
  std::shared_ptr<arrow::Schema> named_physical_schema_;
  std::shared_ptr<memory::ColumnarMemoryPool> arrow_pool_;
  std::unique_ptr<LanceBlobInputSpool> spool_;
  bool closed_ = false;
};

}  // namespace pangrova::lance
