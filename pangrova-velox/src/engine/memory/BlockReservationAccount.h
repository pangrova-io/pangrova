#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>

namespace pangrova::memory {

// The usable reservation and logical allocations have one linearization point.
// External grant/release calls can synchronously re-enter the accounting path:
// no state lock may be held while invoking the transfer function.
class BlockReservationAccount final {
 public:
  using Transfer = std::function<int64_t(int64_t)>;

  struct Snapshot {
    int64_t used_bytes;
    int64_t reserved_bytes;
    std::size_t transfers_in_flight;
    bool closed;
  };

  BlockReservationAccount(int64_t block_size, Transfer transfer);
  BlockReservationAccount(const BlockReservationAccount&) = delete;
  BlockReservationAccount& operator=(const BlockReservationAccount&) = delete;

  // Positive changes are all-or-nothing logical grants. An external partial
  // grant may satisfy a request only with sufficient currently usable credit.
  // A denied rounded grant permits one bounded attempt for the exact deficit.
  // Negative changes release logical usage, clamped to the accounted balance.
  int64_t change(int64_t diff);

  // Called only after the owning MemoryManager and its operations have drained.
  // Retires the remaining reservation, outside the state lock, exactly once.
  int64_t close();
  // Unlike destructor cleanup, a generation change requires a settled ledger.
  int64_t closeAfterDrain();
  Snapshot snapshot() const;

 private:
  class TransferScope final {
   public:
    explicit TransferScope(BlockReservationAccount& owner) : owner_(owner) {}
    ~TransferScope() { owner_.finishTransfer(); }
    TransferScope(const TransferScope&) = delete;
    TransferScope& operator=(const TransferScope&) = delete;
   private:
    BlockReservationAccount& owner_;
  };

  int64_t retire(bool require_drained);
  int64_t acquire(int64_t bytes);
  int64_t release(int64_t bytes);
  int64_t roundRequest(int64_t shortfall) const;
  void releaseExternal(int64_t bytes);
  void ensureOpenLocked() const;
  void beginTransferLocked();
  void finishTransfer() noexcept;

  const int64_t block_size_;
  const Transfer transfer_;
  mutable std::mutex state_mutex_;
  int64_t used_bytes_{0};
  // Excludes any credit already retired into an in-flight release. No other
  // caller may consume that credit while the external callback is outstanding.
  int64_t reserved_bytes_{0};
  std::size_t transfers_in_flight_{0};
  bool closed_{false};
  bool release_uncertain_{false};
};

}  // namespace pangrova::memory
