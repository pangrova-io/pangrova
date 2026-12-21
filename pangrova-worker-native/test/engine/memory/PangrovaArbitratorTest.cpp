#include <folly/ScopeGuard.h>
#include <gtest/gtest.h>

#include <memory>
#include <string>

#include "TestMemoryHelper.h"
#include "engine/memory/PangrovaArbitrator.h"

namespace pangrova::memory {
namespace {

TEST(PangrovaArbitratorTest, KindConstant) {
  EXPECT_STREQ(PangrovaArbitrator::kKind, "PANGROVA");
}

TEST(PangrovaArbitratorTest, DefaultPriorityIsZero) {
  EXPECT_EQ(PangrovaArbitrator::kDefaultPriority, 0);
}

// Test pool tracking using the full Velox runtime (SharedArbitrator path).
// This verifies addPool/removePool/poolCount without requiring JNI.
class EmbeddedMemoryPoolTrackingTest : public ::testing::Test {
 protected:
  void SetUp() override {
    manager_ = pangrova::test::testMemoryManager();
    ASSERT_NE(manager_, nullptr);
  }

  facebook::velox::memory::MemoryManager* manager_{nullptr};
};

TEST_F(EmbeddedMemoryPoolTrackingTest, AddAndRemovePoolsViaMemoryManager) {
  // Create 3 root pools with different names.
  // These go through the MemoryManager which calls the arbitrator's
  // addPool/removePool. In test mode (SharedArbitrator), this verifies
  // the pool lifecycle works correctly.
  auto pool1 = manager_->addRootPool("task_pool_1");
  auto pool2 = manager_->addRootPool("task_pool_2");
  auto pool3 = manager_->addRootPool("task_pool_3");

  ASSERT_NE(pool1, nullptr);
  ASSERT_NE(pool2, nullptr);
  ASSERT_NE(pool3, nullptr);

  // Verify pools have distinct names.
  EXPECT_EQ(pool1->name(), "task_pool_1");
  EXPECT_EQ(pool2->name(), "task_pool_2");
  EXPECT_EQ(pool3->name(), "task_pool_3");

  // Pools can be released (triggers removePool on the arbitrator).
  pool3.reset();
  pool2.reset();
  pool1.reset();
}

TEST_F(EmbeddedMemoryPoolTrackingTest, PoolCapacityTracking) {
  // Create pools and verify they have capacity.
  auto pool = manager_->addRootPool("capacity_test_pool");
  ASSERT_NE(pool, nullptr);

  // Root pools start with some capacity from the arbitrator.
  // The exact value depends on the arbitrator implementation.
  EXPECT_GT(pool->capacity(), 0);

  pool.reset();
}

TEST_F(EmbeddedMemoryPoolTrackingTest, GlobalShrinkReturnsUnusedCapacityToTheSharedArbitrator) {
  auto pool = manager_->addRootPool("shrink_test_pool");
  auto* arbitrator = manager_->arbitrator();
  ASSERT_EQ(arbitrator->kind(), "SHARED");
  const auto before = arbitrator->stats().freeCapacityBytes;
  const auto initialCapacity = pool->capacity();
  ASSERT_GT(initialCapacity, 0);

  // A zero request asks SharedArbitrator to reclaim all unused capacity.
  const auto freed = arbitrator->shrinkCapacity(0, false, false);
  EXPECT_GT(freed, 0);
  EXPECT_EQ(arbitrator->stats().freeCapacityBytes, before + freed);
  EXPECT_LT(pool->capacity(), initialCapacity);
  EXPECT_GE(freed, static_cast<uint64_t>(initialCapacity - pool->capacity()));
}

TEST_F(EmbeddedMemoryPoolTrackingTest, GlobalShrinkPreservesLiveAllocation) {
  auto root = manager_->addRootPool("live_pool");
  auto leaf = root->addLeafChild("live_leaf");
  auto* arbitrator = manager_->arbitrator();
  constexpr uint64_t bytes = 1024 * 1024;
  auto* allocation = leaf->allocate(bytes);
  const auto release = folly::makeGuard([&] { leaf->free(allocation, bytes); });
  const auto before = arbitrator->stats().freeCapacityBytes;
  const auto freed = arbitrator->shrinkCapacity(bytes, false, false);
  EXPECT_GT(freed, 0);
  EXPECT_EQ(arbitrator->stats().freeCapacityBytes, before + freed);
  EXPECT_GE(root->capacity(), bytes);
  EXPECT_EQ(leaf->usedBytes(), bytes);
}

}  // namespace
}  // namespace pangrova::memory
