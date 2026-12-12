#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>

namespace pangrova::result {
// Tracks actual producer, RPC reader and exported buffer lifetimes independently.
class ResultOwnershipState {
 public:
  struct Evidence {
    bool producer_stopped;
    bool authority_revoked;
    bool queue_cleared;
    uint64_t active_readers;
    uint64_t retained_batch_owners;
    bool drained() const;
  };
  void stopProducer();
  // Returns true for the caller that first revokes this authority.
  bool revokeAuthority();
  // Revokes only if the caller still owns the current reader epoch. A stream that a detach or
  // resume superseded must never revoke the authority or report terminal failure for its successor.
  bool revokeAuthorityFor(uint64_t epoch);
  // Atomically revokes the authority and releases the current reader. Returns false without any
  // effect when epoch is no longer current, so a superseded completion cannot abort its successor.
  bool retireReader(uint64_t epoch);
  // Flight checks admission on every payload without taking the lifetime mutex.
  bool authorityRevoked() const noexcept {
    return authority_revoked_.load(std::memory_order_acquire);
  }
  void revokeAndClearQueue();
  // Every admitted Flight stream owns one reader epoch. Only the current epoch may act on the
  // attempt, so a stream that a detach or a resume superseded can never revoke or release the
  // result its successor is reading.
  uint64_t acquireReader();
  void releaseReader(uint64_t epoch) noexcept;
  bool isCurrentReader(uint64_t epoch) const;
  // Detach keeps the authority and its byte queue for a later resume of the same attempt.
  // A detach commits here, while its Flight action is answered: the only reader is released
  // without revoking the authority, so the retained remainder is resumable before the detached
  // stream finishes closing. Returns the generation a resume token must carry, or nullopt when
  // this authority has no live reader left to detach.
  std::optional<uint64_t> beginDetach();
  uint64_t detachGeneration() const noexcept;
  // Re-admits a reader for a detached attempt; the generation must match the detach exactly.
  uint64_t resumeReader(uint64_t generation);
  bool detached() const;
  bool tryAcquireBatch();
  void acquireBatch();
  void releaseBatch() noexcept;
  Evidence evidence() const;
  // Single subscription. An already drained owner delivers immediately, outside the mutex.
  void watchDrain(std::function<void()> listener);

 private:
  Evidence evidenceLocked() const;
  std::function<void()> takeDrainedListenerLocked();
  uint64_t admitReaderLocked();
  mutable std::mutex mutex_;
  std::atomic<bool> authority_revoked_{false};
  std::atomic<uint64_t> detach_generation_{0};
  bool detached_ = false;
  uint64_t reader_epoch_ = 0;
  uint64_t reader_sequence_ = 0;
  bool producer_stopped_ = false;
  bool queue_cleared_ = false;
  uint64_t active_readers_ = 0;
  uint64_t retained_batch_owners_ = 0;
  std::function<void()> drained_listener_;
  bool drain_watched_ = false;
};

}  // namespace pangrova::result
