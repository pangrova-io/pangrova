#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <list>
#include <mutex>
#include <queue>
#include <utility>

namespace pangrova::executor {

// P1-QUEUE-1: Result of a pop operation — distinguishes data, timeout, and closed.
enum class PopResult {
  DATA,     // Item was successfully dequeued.
  TIMEOUT,  // Wait timed out, queue may still have future items.
  CLOSED    // Queue is closed and empty — no more items will arrive.
};

enum class DeferredPushResult { PUSHED, DEFERRED, CLOSED };

// Bounded blocking queue using std::queue + condition_variable.
// Thread-safe: multiple producers and consumers supported.
// close() signals no more items; subsequent push returns false,
// pop returns CLOSED once the queue is drained.
//
// Supports non-blocking backpressure via registerSpaceCallback():
// when a push fails because the queue is full, the caller can register
// a callback that will be invoked when space becomes available. This
// enables Velox Consumer callbacks to return kWaitForConsumer with a
// ContinueFuture instead of busy-waiting.
template <typename T>
class BoundedQueue {
 public:
  explicit BoundedQueue(size_t capacity) : capacity_(capacity) {}

  // Push item with timeout. Returns false if closed or timed out.
  bool push(T item, std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(mutex_);
    bool ok = not_full_.wait_for(lock, timeout, [this] {
      return closed_ || queue_.size() < capacity_;
    });
    if (!ok || closed_) {
      return false;
    }
    queue_.push(std::move(item));
    not_empty_.notify_one();
    return true;
  }

  // Try to push without blocking. Returns false if closed or full.
  bool tryPush(T item) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (closed_ || queue_.size() >= capacity_) {
      return false;
    }
    queue_.push(std::move(item));
    not_empty_.notify_one();
    return true;
  }

  // Atomically enqueue or register a one-shot retry. A separate tryPush()
  // followed by callback registration can race with another producer.
  DeferredPushResult tryPushOrDefer(T item, std::function<void()> retry) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (closed_) {
      return DeferredPushResult::CLOSED;
    }
    if (queue_.size() >= capacity_) {
      space_callbacks_.push_back(std::move(retry));
      return DeferredPushResult::DEFERRED;
    }
    queue_.push(std::move(item));
    not_empty_.notify_one();
    return DeferredPushResult::PUSHED;
  }

  // Pop item with timeout. Returns PopResult to distinguish timeout from closed.
  PopResult pop(T& item, std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(mutex_);
    bool ok = not_empty_.wait_for(lock, timeout, [this] {
      return closed_ || !queue_.empty();
    });
    if (!ok) {
      return PopResult::TIMEOUT;
    }
    if (queue_.empty()) {
      return PopResult::CLOSED;
    }
    item = std::move(queue_.front());
    queue_.pop();
    not_full_.notify_one();
    // The common unblocked path does not construct a callback container.
    // One pop frees one slot; wake exactly one deferred producer.
    if (!space_callbacks_.empty()) {
      std::list<std::function<void()>> ready;
      ready.splice(ready.end(), space_callbacks_, space_callbacks_.begin());
      lock.unlock();
      ready.front()();
    }
    return PopResult::DATA;
  }

  size_t size() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return queue_.size();
  }

  // F-NATIVE-EXEC-08: Expose capacity for queue depth metrics.
  size_t capacity() const { return capacity_; }

  // Register a one-shot callback invoked when space becomes available.
  // Used by Velox Consumer callbacks to fulfill a ContinuePromise when
  // the queue transitions from full to not-full, enabling the Driver
  // thread to resume without busy-waiting.
  //
  // If the queue already has space or is closed, the callback is invoked
  // immediately (outside the lock) and not stored.
  void registerSpaceCallback(std::function<void()> cb) {
    bool invoke_now = false;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (closed_ || queue_.size() < capacity_) {
        invoke_now = true;
      } else {
        space_callbacks_.push_back(std::move(cb));
      }
    }
    if (invoke_now) {
      cb();
    }
  }

  // Signal no more items. Wakes all waiters and fires all space callbacks.
  void close() {
    std::list<std::function<void()>> cbs;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      closed_ = true;
      cbs.swap(space_callbacks_);
      not_empty_.notify_all();
      not_full_.notify_all();
    }
    for (auto& cb : cbs) {
      cb();
    }
  }

  bool isClosed() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return closed_;
  }

  // Discard all queued items. Used during fallback transitions to prevent
  // mixing output formats. Does NOT close the queue.
  void drain() {
    std::lock_guard<std::mutex> lock(mutex_);
    while (!queue_.empty()) {
      queue_.pop();
    }
    not_full_.notify_all();
  }

 private:
  const size_t capacity_;
  std::queue<T> queue_;
  mutable std::mutex mutex_;
  std::condition_variable not_empty_;
  std::condition_variable not_full_;
  bool closed_ = false;
  // FIFO nodes transfer to the consumer in constant time without allocating
  // under its lock. Close swaps all nodes without allocating, even under
  // memory pressure. Each registration retains exactly one callback node.
  // @GuardedBy: mutex_
  std::list<std::function<void()>> space_callbacks_;
};

}  // namespace pangrova::executor
