#include "engine/result/ResultOwnershipState.h"

#include <stdexcept>
#include <utility>

namespace pangrova::result {
bool ResultOwnershipState::Evidence::drained() const {
  return producer_stopped && authority_revoked && queue_cleared &&
      active_readers == 0 && retained_batch_owners == 0;
}
void ResultOwnershipState::stopProducer() {
  std::function<void()> notify;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    producer_stopped_ = true;
    notify = takeDrainedListenerLocked();
  }
  if (notify) notify();
}
bool ResultOwnershipState::revokeAuthority() {
  std::lock_guard<std::mutex> lock(mutex_);
  return !authority_revoked_.exchange(true, std::memory_order_acq_rel);
}
bool ResultOwnershipState::revokeAuthorityFor(uint64_t epoch) {
  std::lock_guard<std::mutex> lock(mutex_);
  if (epoch == 0 || epoch != reader_epoch_) return false;
  return !authority_revoked_.exchange(true, std::memory_order_acq_rel);
}
bool ResultOwnershipState::retireReader(uint64_t epoch) {
  std::function<void()> notify;
  bool retired = false;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (epoch == 0 || epoch != reader_epoch_) return false;
    authority_revoked_.store(true, std::memory_order_release);
    if (active_readers_ == 0) std::terminate();
    --active_readers_;
    reader_epoch_ = 0;
    notify = takeDrainedListenerLocked();
    retired = true;
  }
  if (notify) notify();
  return retired;
}
void ResultOwnershipState::revokeAndClearQueue() {
  std::function<void()> notify;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    authority_revoked_.store(true, std::memory_order_release);
    queue_cleared_ = true;
    notify = takeDrainedListenerLocked();
  }
  if (notify) notify();
}
uint64_t ResultOwnershipState::acquireReader() {
  std::lock_guard<std::mutex> lock(mutex_);
  if (authorityRevoked()) throw std::runtime_error("Result authority was revoked");
  // One authorized Flight stream owns the attempt.
  if (active_readers_ != 0) throw std::runtime_error("Result stream already has a reader");
  if (detached_) throw std::runtime_error("Result stream is detached and requires its resume authority");
  return admitReaderLocked();
}

uint64_t ResultOwnershipState::admitReaderLocked() {
  reader_epoch_ = ++reader_sequence_;
  ++active_readers_;
  return reader_epoch_;
}

std::optional<uint64_t> ResultOwnershipState::beginDetach() {
  std::function<void()> notify;
  std::lock_guard<std::mutex> lock(mutex_);
  if (authorityRevoked() || detached_ || active_readers_ != 1) return std::nullopt;
  --active_readers_;
  detached_ = true;
  reader_epoch_ = 0;
  const uint64_t generation = detach_generation_.fetch_add(1, std::memory_order_acq_rel) + 1;
  notify = takeDrainedListenerLocked();
  if (notify) notify();
  return generation;
}
uint64_t ResultOwnershipState::detachGeneration() const noexcept {
  return detach_generation_.load(std::memory_order_acquire);
}
uint64_t ResultOwnershipState::resumeReader(uint64_t generation) {
  std::lock_guard<std::mutex> lock(mutex_);
  if (authorityRevoked()) throw std::runtime_error("Result authority was revoked");
  if (!detached_ || detachGeneration() != generation) {
    throw std::runtime_error("Result resume does not match its detach generation");
  }
  detached_ = false;
  return admitReaderLocked();
}
bool ResultOwnershipState::isCurrentReader(uint64_t epoch) const {
  std::lock_guard<std::mutex> lock(mutex_);
  return epoch != 0 && epoch == reader_epoch_;
}
bool ResultOwnershipState::detached() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return detached_;
}
void ResultOwnershipState::releaseReader(uint64_t epoch) noexcept {
  std::function<void()> notify;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    // A superseded stream already handed the attempt to its successor; its teardown releases
    // nothing, because the current reader is charged instead.
    if (epoch != reader_epoch_) return;
    if (active_readers_ == 0) std::terminate();
    --active_readers_;
    reader_epoch_ = 0;
    notify = takeDrainedListenerLocked();
  }
  if (notify) notify();
}
bool ResultOwnershipState::tryAcquireBatch() {
  std::lock_guard<std::mutex> lock(mutex_);
  if (authorityRevoked()) return false;
  ++retained_batch_owners_;
  return true;
}
void ResultOwnershipState::acquireBatch() {
  std::lock_guard<std::mutex> lock(mutex_);
  ++retained_batch_owners_;
}
void ResultOwnershipState::releaseBatch() noexcept {
  std::function<void()> notify;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (retained_batch_owners_ == 0) std::terminate();
    --retained_batch_owners_;
    notify = takeDrainedListenerLocked();
  }
  if (notify) notify();
}
ResultOwnershipState::Evidence ResultOwnershipState::evidence() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return evidenceLocked();
}

ResultOwnershipState::Evidence ResultOwnershipState::evidenceLocked() const {
  return {producer_stopped_, authorityRevoked(), queue_cleared_,
      active_readers_, retained_batch_owners_};
}

void ResultOwnershipState::watchDrain(std::function<void()> listener) {
  if (!listener) throw std::invalid_argument("Result drain listener is required");
  std::function<void()> notify;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (drain_watched_) throw std::logic_error("Result drain already has a listener");
    drain_watched_ = true;
    drained_listener_ = std::move(listener);
    notify = takeDrainedListenerLocked();
  }
  if (notify) notify();
}

std::function<void()> ResultOwnershipState::takeDrainedListenerLocked() {
  if (drained_listener_ && evidenceLocked().drained()) return std::exchange(drained_listener_, {});
  return {};
}

}  // namespace pangrova::result
