#include "engine/shuffle/ShuffleEgressPump.h"

#include <stdexcept>

namespace pangrova::shuffle {

void drainSerializedShuffle(
    SerializedShuffleQueue* queue,
    std::chrono::milliseconds poll_timeout,
    const ShuffleBatchConsumer& consumer) {
  if (!queue) {
    throw std::invalid_argument("External shuffle drain requires a queue");
  }
  try {
    if (!consumer) {
      throw std::invalid_argument("External shuffle drain requires a consumer");
    }
    ShuffleBatch batch;
    while (!queue->isAborted()) {
      const auto result = queue->pop(batch, poll_timeout);
      // Abort can occur during a blocking pop. Do not begin another external
      // transfer after observing it; the owner drains any retained bytes.
      if (result == executor::PopResult::CLOSED || queue->isAborted()) {
        return;
      }
      if (result == executor::PopResult::TIMEOUT) {
        continue;
      }
      if (!batch.data) {
        throw std::runtime_error("Native shuffle produced an empty batch buffer");
      }
      if (batch.row_count <= 0) {
        throw std::runtime_error("Native shuffle produced an invalid row count");
      }
      auto bytes = batch.data->coalesce();
      if (bytes.empty()) {
        throw std::runtime_error("Native shuffle produced a zero-byte batch");
      }
      consumer(batch.partition_id, batch.row_count, bytes.data(),
               static_cast<int64_t>(bytes.size()));
    }
  } catch (...) {
    // The drain has stopped consuming. Wake producer pushes before a caller
    // waits for Driver cancellation, retaining the original failure. An
    // existing COMMITTED outcome is immutable under abort().
    queue->abort();
    throw;
  }
}

}  // namespace pangrova::shuffle
