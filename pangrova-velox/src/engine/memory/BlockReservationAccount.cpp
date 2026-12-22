#include "engine/memory/BlockReservationAccount.h"

#include <algorithm>
#include <limits>
#include <stdexcept>
#include <utility>

namespace pangrova::memory {

BlockReservationAccount::BlockReservationAccount(int64_t block_size, Transfer transfer)
    : block_size_(block_size), transfer_(std::move(transfer)) {
  if (block_size_ <= 0 || !transfer_) {
    throw std::invalid_argument("Block reservation requires positive block size and a transfer");
  }
}

int64_t BlockReservationAccount::change(int64_t diff) {
  if (diff == 0) return 0;
  if (diff == std::numeric_limits<int64_t>::min()) {
    throw std::invalid_argument("Block reservation change exceeds its signed accounting domain");
  }
  return diff > 0 ? acquire(diff) : release(-diff);
}

int64_t BlockReservationAccount::roundRequest(int64_t shortfall) const {
  const auto remainder = shortfall % block_size_;
  if (remainder == 0) return shortfall;
  const auto padding = block_size_ - remainder;
  // The exact request remains representable even when the next full block is
  // outside the accounting domain. Never overflow or ask for a smaller grant.
  return shortfall > std::numeric_limits<int64_t>::max() - padding
      ? shortfall : shortfall + padding;
}

int64_t BlockReservationAccount::acquire(int64_t bytes) {
  bool exact = false;
  while (true) {
    int64_t shortfall;
    int64_t request;
    {
      std::lock_guard lock(state_mutex_);
      ensureOpenLocked();
      const auto available = reserved_bytes_ - used_bytes_;
      if (bytes <= available) {
        used_bytes_ += bytes;
        return bytes;
      }
      shortfall = bytes - available;
      request = exact ? shortfall : roundRequest(shortfall);
      beginTransferLocked();
    }

    bool committed = false;
    {
      TransferScope transfer(*this);
      // Java arbitration may synchronously reclaim other pools and re-enter
      // release(). The grant is not usable by any caller until published below.
      const auto granted = transfer_(request);
      if (granted < 0 || granted > request) {
        throw std::runtime_error("External block grant differs from its requested accounting domain");
      }

      int64_t rollback = granted;
      {
        std::lock_guard lock(state_mutex_);
        const auto available = reserved_bytes_ - used_bytes_;
        const auto needed = bytes > available ? bytes - available : 0;
        if (granted >= needed &&
            granted <= std::numeric_limits<int64_t>::max() - reserved_bytes_) {
          reserved_bytes_ += granted;
          used_bytes_ += bytes;
          committed = true;
          rollback = 0;
        }
        // A positive partial grant alone never proves the entire logical
        // request. Uncommitted credit remains owned by this transfer.
      }
      if (rollback > 0) {
        releaseExternal(rollback);
      }
    }
    if (committed) return bytes;
    if (exact || request == shortfall) return 0;
    // A full block can exceed remaining external capacity even when the
    // precise deficit fits. Allow one bounded exact attempt after rollback.
    exact = true;
  }
}

int64_t BlockReservationAccount::release(int64_t bytes) {
  int64_t released;
  int64_t external;
  {
    std::lock_guard lock(state_mutex_);
    ensureOpenLocked();
    released = std::min(bytes, used_bytes_);
    const auto new_used = used_bytes_ - released;
    const auto spare = reserved_bytes_ - new_used;
    external = spare - spare % block_size_;
    if (external > 0) beginTransferLocked();
    used_bytes_ = new_used;
    reserved_bytes_ -= external;
  }
  if (external > 0) {
    TransferScope transfer(*this);
    // The entire retired credit was removed before calling the delegate.
    releaseExternal(external);
  }
  return released;
}

void BlockReservationAccount::releaseExternal(int64_t bytes) {
  try {
    if (transfer_(-bytes) != bytes) {
      throw std::runtime_error("External block release did not confirm its retired credit");
    }
  } catch (...) {
    // Never retry a possibly applied transfer or allow a later close to
    // certify a clean drain after losing confirmation from the JVM.
    std::lock_guard lock(state_mutex_);
    release_uncertain_ = true;
    throw;
  }
}

int64_t BlockReservationAccount::close() {
  return retire(false);
}

int64_t BlockReservationAccount::closeAfterDrain() {
  return retire(true);
}

int64_t BlockReservationAccount::retire(bool require_drained) {
  int64_t remaining;
  {
    std::lock_guard lock(state_mutex_);
    if (require_drained && release_uncertain_) {
      throw std::logic_error("Native reservation has an unconfirmed external release");
    }
    if (require_drained && used_bytes_ != 0) {
      throw std::logic_error("Native reservation still has live allocations");
    }
    if (transfers_in_flight_ != 0) {
      throw std::logic_error("Cannot close a block reservation with outstanding transfers");
    }
    if (closed_) return 0;
    remaining = reserved_bytes_;
    if (remaining > 0) beginTransferLocked();
    used_bytes_ = 0;
    reserved_bytes_ = 0;
    closed_ = true;
  }
  if (remaining > 0) {
    TransferScope transfer(*this);
    releaseExternal(remaining);
  }
  return remaining;
}

BlockReservationAccount::Snapshot BlockReservationAccount::snapshot() const {
  std::lock_guard lock(state_mutex_);
  return Snapshot{used_bytes_, reserved_bytes_, transfers_in_flight_, closed_};
}

void BlockReservationAccount::ensureOpenLocked() const {
  if (closed_) throw std::logic_error("Block reservation is closed");
}

void BlockReservationAccount::beginTransferLocked() {
  if (transfers_in_flight_ == std::numeric_limits<std::size_t>::max()) {
    throw std::overflow_error("Block reservation transfer count exceeds its accounting domain");
  }
  ++transfers_in_flight_;
}

void BlockReservationAccount::finishTransfer() noexcept {
  std::lock_guard lock(state_mutex_);
  --transfers_in_flight_;
}

}  // namespace pangrova::memory
