#include <gtest/gtest.h>

#include <atomic>
#include <future>

#include "engine/resource/artifact/cache/ArtifactCacheCompletionWait.h"

namespace pangrova::resource::test {

TEST(ArtifactCacheCompletionWaitTest, CancelledFollowerLeavesLeaderAndOtherFollowerIntact) {
  using namespace std::chrono_literals;
  std::condition_variable ready;
  std::mutex mutex;
  bool complete = false;
  std::atomic<bool> cancelled{false};
  std::atomic<bool> observed{false};
  std::promise<void> entered;
  auto entered_future = entered.get_future();
  auto follower = std::async(std::launch::async, [&] {
    std::unique_lock lock(mutex);
    return waitForArtifactCacheCompletion(ready, lock,
        [&] { return complete; }, [&] {
          if (!observed.exchange(true)) entered.set_value();
          return cancelled.load();
        });
  });
  entered_future.wait();
  // No notification from the leader: private cancellation must unblock the
  // follower independently of the leader completing its actual backend call.
  cancelled.store(true);
  auto follower_status = follower.wait_for(1s);
  auto other = std::async(std::launch::async, [&] {
    std::unique_lock lock(mutex);
    return waitForArtifactCacheCompletion(ready, lock,
        [&] { return complete; }, [] { return false; });
  });
  auto other_status = other.wait_for(100ms);
  {
    std::lock_guard lock(mutex);
    EXPECT_FALSE(complete);
    // Always release both futures, including a regression that fails to
    // observe cancellation, so the test itself cannot hang.
    complete = true;
  }
  ready.notify_all();
  EXPECT_EQ(follower_status, std::future_status::ready);
  EXPECT_FALSE(follower.get());
  EXPECT_EQ(other_status, std::future_status::timeout);
  EXPECT_TRUE(other.get());
}

TEST(ArtifactCacheCompletionWaitTest, CancelledFollowerCannotAcquireCompletedResult) {
  std::condition_variable ready;
  std::mutex mutex;
  std::unique_lock lock(mutex);
  EXPECT_FALSE(waitForArtifactCacheCompletion(
      ready, lock, [] { return true; }, [] { return true; }));
  EXPECT_TRUE(waitForArtifactCacheCompletion(
      ready, lock, [] { return true; }, [] { return false; }));
}

TEST(ArtifactCacheCompletionWaitTest, WaitingTasksOwnSeparateDeadline) {
  using namespace std::chrono_literals;
  std::condition_variable ready;
  std::mutex mutex;
  std::unique_lock lock(mutex);
  const auto deadline = std::chrono::steady_clock::now() + 75ms;
  EXPECT_FALSE(waitForArtifactCacheCompletion(
      ready, lock, [] { return false; },
      [&] { return std::chrono::steady_clock::now() >= deadline; }));
  EXPECT_LT(std::chrono::steady_clock::now() - deadline, 1s);
}

}  // namespace pangrova::resource::test
