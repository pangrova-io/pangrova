#pragma once

#include <chrono>
#include <condition_variable>
#include <mutex>

namespace pangrova::artifact {

/**
 * Wait for the shared leader result without making a waiting task depend on
 * another task's backend deadline. Only the leader owns load completion and
 * publication. Cancellation of a follower does not mutate that shared state.
 *
 * Both predicates are non-blocking and must not acquire the cache lock.
 * complete() is observed under lock, cancelled() reflects the waiting task.
 */
template <typename Complete, typename Cancelled>
bool waitForArtifactCacheCompletion(std::condition_variable& ready,
    std::unique_lock<std::mutex>& lock, Complete complete, Cancelled cancelled) {
  for (;;) {
    if (cancelled()) return false;
    if (complete()) return true;
    // A task's private cancellation/deadline does not notify the shared
    // cache condition. Poll it at a bounded cadence even on a quiet leader.
    ready.wait_for(lock, std::chrono::milliseconds(50), complete);
  }
}

}  // namespace pangrova::artifact
