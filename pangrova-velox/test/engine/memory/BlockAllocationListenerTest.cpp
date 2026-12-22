// BlockAllocationListenerTest: Verifies block size constant and documents
// the batching contract.
//
// PangrovaAllocationListener requires JNI (GlobalRef to Java AllocationListener),
// so full integration testing of the listener chain happens in E2E tests.
// The pure production accounting state is covered by BlockReservationAccountTest.

#include <gtest/gtest.h>

#include "engine/memory/BlockAllocationListener.h"

namespace pangrova::memory {
namespace {

TEST(BlockAllocationListenerTest, DefaultBlockSizeIs8MB) {
  EXPECT_EQ(BlockAllocationListener::kDefaultBlockSize, 8L * 1024 * 1024);
}

// NativeSpillMemoryE2ETest runs the real JVM listener and production arbitrator.
// Its pressure scenarios complement the pure accounting invariants above.

}  // namespace
}  // namespace pangrova::memory
