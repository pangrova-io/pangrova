#pragma once

#include <arrow/record_batch.h>

#include "engine/result/ResultPayloadQueue.h"

namespace pangrova::result {

// One lazily exported source batch. Its producer is suspended until its last
// frame is admitted. Preparation uses the same actual task memory allocator.
class ResultBatchCursor final {
 public:
  using PrepareBatch = std::function<arrow::Result<std::shared_ptr<arrow::RecordBatch>>()>;

  static arrow::Result<ResultPayloadQueue::FrameSource> makeSource(
      PrepareBatch prepare, int64_t maximumFrameBytes, std::shared_ptr<arrow::MemoryPool> memory,
      std::shared_ptr<ResultOwnershipState> ownership, std::shared_ptr<void> task);

 private:
  ResultBatchCursor(PrepareBatch prepare, int64_t maximumFrameBytes,
                    std::shared_ptr<arrow::MemoryPool> memory,
                    std::shared_ptr<ResultOwnershipState> ownership, std::shared_ptr<void> task);
  struct Deleter {
    void operator()(ResultBatchCursor* cursor) const noexcept { delete cursor; }
  };
  ~ResultBatchCursor();
  arrow::Result<ResultPayloadQueue::Step> next(int64_t availableBytes);

  PrepareBatch prepare_;
  const int64_t maximum_frame_bytes_;
  std::shared_ptr<arrow::MemoryPool> memory_;
  std::shared_ptr<ResultOwnershipState> ownership_;
  std::shared_ptr<void> task_;
  std::shared_ptr<arrow::RecordBatch> batch_;
  int64_t offset_ = 0;
  int64_t preferred_rows_ = 0;
};
}  // namespace pangrova::result
