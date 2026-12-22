// BlockAllocationListener: Batches small memory allocations into block-sized
// chunks before delegating to PangrovaAllocationListener, reducing JNI call
// frequency.
//
// Default block size: 8MB (configurable). When accumulated allocation within
// the current block reaches block_size, a single JNI reserve call is made
// for the entire block. Releases follow the same batching logic.
//
// Thread-safe: a short state lock linearizes grants and releases. The external
// callback is always invoked with no state lock held, including during reclaim.
//
// Placement: memory/ — memory coordination components.
#pragma once

#include <cstdint>
#include <memory>

#include "engine/memory/BlockReservationAccount.h"

namespace pangrova::memory {

class PangrovaAllocationListener;
class PangrovaArbitrator;

class BlockAllocationListener {
 public:
  static constexpr int64_t kDefaultBlockSize = 8L * 1024 * 1024;  // 8MB

  // Construct with delegate listener and block size.
  // delegate: ownership transferred; must not be null.
  // block_size: must be positive.
  BlockAllocationListener(
      std::unique_ptr<PangrovaAllocationListener> delegate,
      int64_t block_size = kDefaultBlockSize);

  ~BlockAllocationListener();

  // Non-copyable, non-movable (owns delegate).
  BlockAllocationListener(const BlockAllocationListener&) = delete;
  BlockAllocationListener& operator=(const BlockAllocationListener&) = delete;
  BlockAllocationListener(BlockAllocationListener&&) = delete;
  BlockAllocationListener& operator=(BlockAllocationListener&&) = delete;

  // Batched allocation change notification.
  //
  // diff > 0 (allocation):
  //   Existing reservation is consumed atomically under the short state lock.
  //   Additional blocks are reserved outside the state lock and revalidated.
  //   Returns actual granted bytes (0 = denied by Java side).
  //
  // diff < 0 (deallocation):
  //   Accumulates release. When accumulated release reaches block size,
  //   delegates unreserve to PangrovaAllocationListener.
  //   Returns |diff|.
  //
  // diff == 0: no-op, returns 0.
  int64_t allocationChanged(int64_t diff);

  // Called after Worker and Native tasks have drained, before detaching the arbitrator.
  void closeAfterDrain();

  // Committed usable reservation (excluding externally retired in-flight credit).
  int64_t reservedBytes() const {
    return reservation_.snapshot().reserved_bytes;
  }

  // Currently committed logical usage.
  int64_t currentBlockUsed() const {
    return reservation_.snapshot().used_bytes;
  }

  // P1-12: Expose non-JVM thread allocations for memory snapshot reporting.
  int64_t nonJvmAllocatedBytes() const;

  // Task 27.7: forward the PangrovaArbitrator-managed non-JVM root pool
  // delegate to the inner PangrovaAllocationListener.
  void setNonJvmRootPoolDelegate(PangrovaArbitrator* arbitrator);

 private:
  std::unique_ptr<PangrovaAllocationListener> delegate_;
  BlockReservationAccount reservation_;
};

}  // namespace pangrova::memory
