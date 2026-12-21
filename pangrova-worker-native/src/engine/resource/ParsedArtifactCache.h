// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <typeindex>
#include <unordered_map>
#include <utility>
#include <vector>

namespace pangrova::resource {

/** Process-wide weighted LRU for all parsed immutable artifact structures.
 * Evicted entries with outstanding leases remain resident and charged until
 * they can actually be destroyed. Active lookup ownership and memory
 * ownership are separate: invalidation never grants premature capacity.
 * The Native runtime owns configuration and shutdown; typed index consumers
 * use this cache for lookup and eviction, not independent lifecycle control.
 */
class ParsedArtifactCache final {
 public:
  template <typename T>
  struct LoadedArtifact final {
    // The loader transfers its sole payload ownership. It must not retain
    // shared or weak aliases to that original control block. The cache
    // creates the lease control block used by all consumers.
    std::shared_ptr<T> value;
    uint64_t resident_bytes{0};
  };

  static ParsedArtifactCache& instance();

  template <typename T>
  std::shared_ptr<T> getOrLoad(
      const std::string& key,
      const std::function<uint64_t()>& declared_bytes,
      const std::function<LoadedArtifact<T>(uint64_t)>& loader,
      const std::function<void()>& checkpoint = {}) {
    if (checkpoint) checkpoint();
    std::shared_ptr<LoadState> load;
    {
      std::unique_lock<std::mutex> lock(mu_);
      if (capacity_bytes_ == 0 || key.empty()) {
        return nullptr;
      }
      auto cached = cache_.find(key);
      if (cached != cache_.end()) {
        lru_.splice(lru_.begin(), lru_, cached->second.position);
        return cached->second.type == std::type_index(typeid(T))
            ? std::static_pointer_cast<T>(cached->second.lease.value)
            : nullptr;
      }
      auto loading = loads_.find(key);
      if (loading != loads_.end()) {
        load = loading->second;
        if (load->invalidated) {
          return nullptr;
        }
        // A follower can outlive its task deadline while an unrelated owner
        // parses the same graph. Its cancellation must leave that load intact.
        while (!load->complete) {
          load->ready.wait_for(lock, std::chrono::milliseconds(50), [&] { return load->complete; });
          if (checkpoint) {
            lock.unlock();
            checkpoint();
            lock.lock();
          }
        }
        return load->type == std::type_index(typeid(T))
            ? std::static_pointer_cast<T>(load->value)
            : nullptr;
      }
      load = std::make_shared<LoadState>();
      load->type = std::type_index(typeid(T));
      loads_.emplace(key, load);
    }

    uint64_t reservation = 0;
    try {
      reservation = declared_bytes();
    } catch (...) {
      finishFailedLoad(key, load, 0);
      return nullptr;
    }
    {
      std::lock_guard<std::mutex> lock(mu_);
      reapRetired();
      bool admitted = !load->invalidated &&
          reservation > 0 && reservation <= capacity_bytes_;
      try {
        while (admitted && !fits(reservation)) {
          if (!evictLRU()) {
            reapRetired();
            admitted = fits(reservation);
            break;
          }
        }
      } catch (...) {
        // No reservation was taken yet. A retirement-metadata allocation
        // failure must still complete the coalescing owner and wake waiters.
        admitted = false;
      }
      if (!admitted) {
        completeFailedLoad(key, load);
        return nullptr;
      }
      reserved_bytes_ += reservation;
    }

    LoadedArtifact<T> loaded;
    try {
      loaded = loader(reservation);
    } catch (...) {
      finishFailedLoad(key, load, reservation);
      return nullptr;
    }
    OwnedLease lease;
    if (loaded.value && loaded.value.use_count() == 1 &&
        loaded.resident_bytes > 0 && loaded.resident_bytes <= reservation) {
      try {
        lease = makeOwnedLease(std::move(loaded.value));
      } catch (...) {
        // The reservation remains charged until any transferred value is
        // destroyed; a failure to allocate lease metadata cannot publish it.
      }
    }
    std::unique_lock<std::mutex> lock(mu_);
    const bool admitted = !load->invalidated && lease.value &&
        loaded.resident_bytes <= capacity_bytes_ - used_bytes_ &&
        insertActive(key, lease, loaded.resident_bytes,
                     std::type_index(typeid(T)));
    if (!admitted) {
      // Do not return rejected capacity while the loader's local value is
      // still resident. Keep its reservation and coalescing owner until
      // destruction completes, without holding the cache mutex.
      lock.unlock();
      lease.value.reset();
      loaded.value.reset();
      lock.lock();
      reserved_bytes_ -= reservation;
      completeFailedLoad(key, load);
      return nullptr;
    }
    reserved_bytes_ -= reservation;
    used_bytes_ += loaded.resident_bytes;
    load->value = lease.value;
    load->complete = true;
    loads_.erase(key);
    load->ready.notify_all();
    return std::static_pointer_cast<T>(lease.value);
  }

  /** Reconfigure lookup capacity without discarding outstanding memory charges. */
  void configure(uint64_t capacity_bytes);
  /** Disable admissions and retire active lookup entries; live leases remain charged.
   * If loads are in flight, fence their publication and throw until the caller drains them.
   */
  void shutdown();
  /** Invalidate lookup and in-flight publication, but never revoke existing leases. */
  void evict(const std::string& key);
  bool enabled() const;
  uint64_t capacityBytes() const;
  /** Resident bytes, including retired leases; reclaims fully unleased retired values. */
  uint64_t usedBytes() const;
  uint64_t reservedBytes() const;
  /** Number of active lookup entries, not retired leased values. */
  size_t size() const;

 private:
  struct ReleaseReceipt final {
    std::atomic<bool> released{false};
  };

  struct LeaseOwner final {
    LeaseOwner(std::shared_ptr<void> payload, std::shared_ptr<ReleaseReceipt> release_receipt);
    ~LeaseOwner();

    std::shared_ptr<void> value;
    std::shared_ptr<ReleaseReceipt> receipt;
  };

  struct OwnedLease final {
    std::shared_ptr<void> value;
    std::shared_ptr<ReleaseReceipt> receipt;
  };

  struct Entry final {
    OwnedLease lease;
    uint64_t bytes{0};
    std::type_index type{typeid(void)};
    std::list<const std::string*>::iterator position;
  };
  using ActiveEntries = std::unordered_map<std::string, Entry>;

  struct RetiredEntry final {
    std::shared_ptr<ReleaseReceipt> receipt;
    uint64_t bytes{0};
  };

  struct LoadState final {
    bool complete{false};
    bool invalidated{false};
    std::shared_ptr<void> value;
    std::type_index type{typeid(void)};
    std::condition_variable ready;
  };

  ParsedArtifactCache() = default;
  bool fits(uint64_t bytes) const;
  bool evictLRU();
  static OwnedLease makeOwnedLease(std::shared_ptr<void> value);
  bool insertActive(const std::string& key, const OwnedLease& lease,
                    uint64_t bytes, std::type_index type);
  void retireActive(ActiveEntries::iterator entry);
  void retireAllActive();
  void reapRetired() const;
  void completeFailedLoad(
      const std::string& key,
      const std::shared_ptr<LoadState>& load);
  void finishFailedLoad(
      const std::string& key,
      const std::shared_ptr<LoadState>& load,
      uint64_t reservation);

  mutable std::mutex mu_;
  ActiveEntries cache_;
  std::unordered_map<std::string, std::shared_ptr<LoadState>> loads_;
  // Map node keys remain stable across rehash. Retire each list position
  // before erasing its map node, so only the map owns the key bytes.
  std::list<const std::string*> lru_;
  // A retired receipt, unlike weak_ptr.expired() or use_count(), proves
  // actual payload destruction has ended. It does not keep the value alive.
  // Reap completed receipts on admission, accounting or lifecycle operations.
  mutable std::vector<RetiredEntry> retired_;
  uint64_t capacity_bytes_{0};
  mutable uint64_t used_bytes_{0};
  uint64_t reserved_bytes_{0};
};

}  // namespace pangrova::resource
