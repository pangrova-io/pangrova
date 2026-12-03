#include <gtest/gtest.h>

#include <algorithm>
#include <barrier>
#include <chrono>
#include <thread>
#include <vector>

#include "engine/executor/queue/BoundedQueue.h"

namespace pangrova::executor::test {
namespace {

using namespace std::chrono_literals;

TEST(BoundedQueueTest, WakesOneDeferredDriverPerPopInRegistrationOrder) {
  constexpr int driver_count = 512;
  BoundedQueue<int> queue(1);
  ASSERT_TRUE(queue.tryPush(0));
  std::vector<int> woken;
  for (int driver = 1; driver <= driver_count; ++driver) {
    EXPECT_EQ(queue.tryPushOrDefer(driver, [&, driver] {
      woken.push_back(driver);
      // Reenter queue operations: wakeups must run outside its mutex.
      EXPECT_TRUE(queue.tryPush(driver));
    }), DeferredPushResult::DEFERRED);
  }
  int batch = -1;
  for (int row = 0; row <= driver_count; ++row) {
    ASSERT_EQ(queue.pop(batch, 10ms), PopResult::DATA);
    EXPECT_EQ(batch, row);
    EXPECT_EQ(woken.size(), std::min(row + 1, driver_count));
    if (row < driver_count) EXPECT_EQ(woken.back(), row + 1);
  }
  EXPECT_EQ(queue.pop(batch, 0ms), PopResult::TIMEOUT);
  queue.close();
  EXPECT_EQ(queue.pop(batch, 0ms), PopResult::CLOSED);
}

TEST(BoundedQueueTest, ConcurrentDeferredDriversDeliverEachBatchExactlyOnce) {
  constexpr int driver_count = 32;
  BoundedQueue<int> queue(1);
  ASSERT_TRUE(queue.tryPush(0));
  std::barrier all_drivers(driver_count);
  std::vector<std::thread> drivers;
  for (int driver = 1; driver <= driver_count; ++driver) {
    drivers.emplace_back([&, driver] {
      all_drivers.arrive_and_wait();
      EXPECT_EQ(queue.tryPushOrDefer(driver, [&, driver] {
        EXPECT_TRUE(queue.tryPush(driver));
      }), DeferredPushResult::DEFERRED);
    });
  }
  for (auto& driver : drivers) driver.join();

  std::vector<int> observed;
  int batch = -1;
  for (int row = 0; row <= driver_count; ++row) {
    ASSERT_EQ(queue.pop(batch, 10ms), PopResult::DATA);
    observed.push_back(batch);
  }
  std::sort(observed.begin(), observed.end());
  for (int row = 0; row <= driver_count; ++row) EXPECT_EQ(observed.at(row), row);
  EXPECT_EQ(queue.pop(batch, 0ms), PopResult::TIMEOUT);
}

TEST(BoundedQueueTest, ClosingWakesDeferredCallbacksOnceAndRetainsQueuedBatch) {
  BoundedQueue<int> queue(1);
  ASSERT_TRUE(queue.tryPush(7));
  std::vector<int> woken;
  for (int driver = 0; driver < 128; ++driver) {
    queue.registerSpaceCallback([&, driver] {
      woken.push_back(driver);
      EXPECT_EQ(queue.tryPushOrDefer(driver, [] {}), DeferredPushResult::CLOSED);
    });
  }
  queue.close();
  queue.close();
  ASSERT_EQ(woken.size(), 128);
  for (int driver = 0; driver < 128; ++driver) EXPECT_EQ(woken.at(driver), driver);
  int batch = -1;
  ASSERT_EQ(queue.pop(batch, 0ms), PopResult::DATA);
  EXPECT_EQ(batch, 7);
  EXPECT_EQ(queue.pop(batch, 0ms), PopResult::CLOSED);
  int immediate_at_close = 0;
  queue.registerSpaceCallback([&] { ++immediate_at_close; });
  EXPECT_EQ(immediate_at_close, 1);
}

}  // namespace
}  // namespace pangrova::executor::test
