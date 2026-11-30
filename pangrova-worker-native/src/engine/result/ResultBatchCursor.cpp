#include "engine/result/ResultBatchCursor.h"

#include <arrow/util/byte_size.h>

#include <algorithm>
#include <utility>

#include "engine/result/ResultFrameCredit.h"
#include "engine/result/ResultOwnershipState.h"

namespace pangrova::result {

ResultBatchCursor::ResultBatchCursor(PrepareBatch prepare, int64_t maximumFrameBytes,
                                     std::shared_ptr<arrow::MemoryPool> memory,
                                     std::shared_ptr<ResultOwnershipState> ownership,
                                     std::shared_ptr<void> task)
    : prepare_(std::move(prepare)),
      maximum_frame_bytes_(maximumFrameBytes),
      memory_(std::move(memory)),
      ownership_(std::move(ownership)),
      task_(std::move(task)) {}

ResultBatchCursor::~ResultBatchCursor() {
  batch_.reset();
  prepare_ = {};
  task_.reset();
  memory_.reset();
  ownership_->releaseBatch();
}

arrow::Result<ResultPayloadQueue::FrameSource> ResultBatchCursor::makeSource(
    PrepareBatch prepare, int64_t maximumFrameBytes, std::shared_ptr<arrow::MemoryPool> memory,
    std::shared_ptr<ResultOwnershipState> ownership, std::shared_ptr<void> task) {
  if (!prepare || !memory || !ownership || maximumFrameBytes <= 0) {
    return arrow::Status::Invalid("Result source lacks its task allocator or frame grant");
  }
  if (!ownership->tryAcquireBatch()) return arrow::Status::Cancelled("Result source authority was revoked");
  // Explicit transfer of the acquired owner, including allocation failure.
  std::unique_ptr<ResultBatchCursor, Deleter> cursor;
  try {
    cursor.reset(new ResultBatchCursor(std::move(prepare), maximumFrameBytes, std::move(memory), ownership,
                                       std::move(task)));
  } catch (...) {
    prepare = {};
    task.reset();
    memory.reset();
    ownership->releaseBatch();
    throw;
  }
  std::shared_ptr<ResultBatchCursor> shared(std::move(cursor));
  return ResultPayloadQueue::FrameSource(
      [shared = std::move(shared)](int64_t availableBytes) { return shared->next(availableBytes); });
}

arrow::Result<ResultPayloadQueue::Step> ResultBatchCursor::next(int64_t availableBytes) {
  if (!ResultFrameCredit::fits(maximum_frame_bytes_, availableBytes)) {
    return arrow::Status::Invalid("Result source lacks a valid serialization reservation");
  }
  if (ownership_->authorityRevoked()) return arrow::Status::Cancelled("Result source authority was revoked");
  if (!batch_) {
    if (!prepare_) return arrow::Status::Invalid("Result source was exhausted");
    ARROW_ASSIGN_OR_RAISE(batch_, prepare_());
    prepare_ = {};
    if (!batch_ || batch_->num_rows() <= 0) {
      return arrow::Status::Invalid("Result source has no rows");
    }
    preferred_rows_ = batch_->num_rows();
  }
  auto options = arrow::ipc::IpcWriteOptions::Defaults();
  options.memory_pool = memory_.get();
  options.use_threads = false;
  int64_t rows = std::min(preferred_rows_, batch_->num_rows() - offset_);
  if (rows <= 0) return arrow::Status::Invalid("Result source was exhausted");
  while (rows > 0) {
    if (ownership_->authorityRevoked())
      return arrow::Status::Cancelled("Result source authority was revoked");
    const auto slice = batch_->Slice(offset_, rows);
    // Use the actual referenced ranges to avoid attempting to encode an
    // obviously wide candidate. This is a sizing preflight, not a resident
    // byte count: shared/dictionary bytes may be counted repeatedly.
    if (rows > 1 || availableBytes < maximum_frame_bytes_) {
      ARROW_ASSIGN_OR_RAISE(auto referencedBytes, arrow::util::ReferencedBufferSize(*slice));
      if (referencedBytes > availableBytes) {
        if (rows > 1) {
          rows /= 2;
          continue;
        }
        return ResultPayloadQueue::Step{{}, false, std::min(referencedBytes, maximum_frame_bytes_)};
      }
    }
    arrow::ipc::IpcPayload payload;
    ARROW_RETURN_NOT_OK(arrow::ipc::GetRecordBatchPayload(*slice, options, &payload));
    const auto bytes = arrow::ipc::GetPayloadSize(payload, options);
    if (bytes <= 0) return arrow::Status::Invalid("Result payload has no positive wire size");
    if (ResultFrameCredit::fits(availableBytes, bytes)) {
      offset_ += rows;
      if (availableBytes == maximum_frame_bytes_) preferred_rows_ = rows;
      const auto finished = offset_ == batch_->num_rows();
      auto frame = ResultPayloadQueue::Frame(std::move(payload), bytes, memory_, ownership_, task_);
      if (finished) batch_.reset();
      return ResultPayloadQueue::Step{std::move(frame), finished};
    }
    // Destroy unsuccessful serialized candidate before trying a smaller slice.
    // A single row cannot be split without changing its logical value.
    if (rows == 1) {
      if (bytes <= maximum_frame_bytes_) {
        return ResultPayloadQueue::Step{{}, false, bytes};
      }
      return arrow::Status::CapacityError(
          "A single result row exceeds the admitted Arrow Flight frame ceiling");
    }
    rows /= 2;
  }
  return arrow::Status::Invalid("Result source was exhausted");
}
}  // namespace pangrova::result
