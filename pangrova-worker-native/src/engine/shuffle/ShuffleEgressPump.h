#pragma once

#include <chrono>
#include <cstdint>
#include <functional>

#include "engine/shuffle/SerializedShuffleQueue.h"

namespace pangrova::shuffle {

using ShuffleBatchConsumer =
    std::function<void(int32_t, int64_t, const uint8_t*, int64_t)>;

// Drains one producer queue in FIFO order until closed and empty or aborted.
// A transfer/validation failure aborts the producer queue before propagation;
// the owner remains responsible for draining any retained payloads.
void drainSerializedShuffle(
    SerializedShuffleQueue* queue,
    std::chrono::milliseconds poll_timeout,
    const ShuffleBatchConsumer& consumer);

}  // namespace pangrova::shuffle
