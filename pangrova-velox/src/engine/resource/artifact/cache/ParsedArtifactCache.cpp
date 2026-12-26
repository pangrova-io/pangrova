// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "engine/resource/artifact/cache/ParsedArtifactCache.h"

#include <stdexcept>
#include <utility>

namespace pangrova::resource {

ParsedArtifactCache& ParsedArtifactCache::instance() {
  static ParsedArtifactCache cache;
  return cache;
}

void ParsedArtifactCache::configure(uint64_t capacity_bytes) {
  if (capacity_bytes == 0) {
    throw std::invalid_argument(
        "Parsed artifact cache requires a positive byte capacity");
  }
  std::lock_guard<std::mutex> lock(mu_);
  if (!loads_.empty()) {
    throw std::logic_error("Cannot configure parsed artifact cache during a load");
  }
  reapRetired();
  // Reject a known-impossible capacity before changing the lookup. The
  // final receipt check also covers weak leases reacquired during retirement.
  uint64_t retained = used_bytes_;
  for (const auto& [key, entry] : cache_) {
    if (entry.lease.value.use_count() == 1) {
      retained -= entry.bytes;
    }
  }
  if (retained > capacity_bytes) {
    throw std::invalid_argument(
        "Parsed artifact cache capacity is below outstanding leased bytes");
  }
  retireAllActive();
  // A weak reference may have acquired a lease just before retirement.
  // Keep the previous capacity unless actual release receipts prove the
  // new one fits; no stale lookup is restored on this rare race.
  if (used_bytes_ > capacity_bytes) {
    throw std::invalid_argument(
        "Parsed artifact cache capacity is below outstanding leased bytes");
  }
  reserved_bytes_ = 0;
  capacity_bytes_ = capacity_bytes;
}

void ParsedArtifactCache::shutdown() {
  std::lock_guard<std::mutex> lock(mu_);
  // The first stop request fences new admissions even if draining or
  // retirement metadata allocation still requires a caller retry.
  capacity_bytes_ = 0;
  if (!loads_.empty()) {
    // A failed shutdown has still fenced new work. Callers must drain and
    // retry; never publish an in-flight result or drop its reservation.
    for (auto& [key, load] : loads_) {
      load->invalidated = true;
    }
    throw std::logic_error("Cannot stop parsed artifact cache during a load");
  }
  reapRetired();
  retireAllActive();
  if (retired_.empty()) {
    std::vector<RetiredEntry>().swap(retired_);
  }
  reserved_bytes_ = 0;
}

void ParsedArtifactCache::evict(const std::string& key) {
  std::lock_guard<std::mutex> lock(mu_);
  reapRetired();
  auto loading = loads_.find(key);
  if (loading != loads_.end()) {
    loading->second->invalidated = true;
  }
  auto entry = cache_.find(key);
  if (entry == cache_.end()) {
    return;
  }
  retireActive(entry);
}

bool ParsedArtifactCache::enabled() const {
  std::lock_guard<std::mutex> lock(mu_);
  return capacity_bytes_ > 0;
}

uint64_t ParsedArtifactCache::capacityBytes() const {
  std::lock_guard<std::mutex> lock(mu_);
  return capacity_bytes_;
}

uint64_t ParsedArtifactCache::usedBytes() const {
  std::lock_guard<std::mutex> lock(mu_);
  reapRetired();
  return used_bytes_;
}

uint64_t ParsedArtifactCache::reservedBytes() const {
  std::lock_guard<std::mutex> lock(mu_);
  return reserved_bytes_;
}

size_t ParsedArtifactCache::size() const {
  std::lock_guard<std::mutex> lock(mu_);
  return cache_.size();
}

bool ParsedArtifactCache::fits(uint64_t bytes) const {
  return used_bytes_ <= capacity_bytes_ - bytes &&
      reserved_bytes_ <= capacity_bytes_ - bytes - used_bytes_;
}

bool ParsedArtifactCache::evictLRU() {
  for (auto iterator = lru_.rbegin(); iterator != lru_.rend(); ++iterator) {
    auto entry = cache_.find(**iterator);
    if (entry == cache_.end() || entry->second.lease.value.use_count() != 1) {
      continue;
    }
    retireActive(entry);
    return true;
  }
  return false;
}

ParsedArtifactCache::LeaseOwner::LeaseOwner(
    std::shared_ptr<void> payload, std::shared_ptr<ReleaseReceipt> release_receipt)
    : value(std::move(payload)), receipt(std::move(release_receipt)) {}

ParsedArtifactCache::LeaseOwner::~LeaseOwner() {
  // Releasing the transferred payload may run its destructor. Weak leases
  // can race with cache eviction, so only this post-destruction receipt
  // permits the accounting charge to be reclaimed.
  value.reset();
  receipt->released.store(true, std::memory_order_release);
}

ParsedArtifactCache::OwnedLease ParsedArtifactCache::makeOwnedLease(
    std::shared_ptr<void> value) {
  auto receipt = std::make_shared<ReleaseReceipt>();
  auto owner = std::make_shared<LeaseOwner>(std::move(value), receipt);
  auto lease = std::shared_ptr<void>(owner, owner->value.get());
  return {std::move(lease), std::move(receipt)};
}

bool ParsedArtifactCache::insertActive(
    const std::string& key,
    const OwnedLease& lease,
    uint64_t bytes,
    std::type_index type) {
  // An entry's list iterator avoids a second lookup on each hit; the
  // LRU borrows the stable map key rather than storing another string.
  // Roll back the map insertion if list allocation fails so the load
  // can release its reservation and wake waiters normally.
  try {
    auto [entry, inserted] = cache_.emplace(key, Entry{lease, bytes, type, {}});
    if (!inserted) {
      return false;
    }
    try {
      lru_.push_front(&entry->first);
    } catch (...) {
      cache_.erase(entry);
      return false;
    }
    entry->second.position = lru_.begin();
    return true;
  } catch (...) {
    return false;
  }
}

void ParsedArtifactCache::retireActive(ActiveEntries::iterator entry) {
  // Stage the receipt before removing the active key. Even an apparently
  // unleased value may be reacquired by an external weak lease at this time.
  retired_.push_back({entry->second.lease.receipt, entry->second.bytes});
  lru_.erase(entry->second.position);
  cache_.erase(entry);
  // Common unleased eviction releases immediately, without rescanning other
  // retired receipts or allocating one record per LRU replacement forever.
  if (retired_.back().receipt->released.load(std::memory_order_acquire)) {
    used_bytes_ -= retired_.back().bytes;
    retired_.pop_back();
  }
}

void ParsedArtifactCache::retireAllActive() {
  // Allocate all retirement capacity before mutation; copying a shared
  // receipt into reserved space is nonthrowing.
  if (cache_.size() > retired_.max_size() - retired_.size()) {
    throw std::length_error("Parsed artifact retirement capacity overflows");
  }
  retired_.reserve(retired_.size() + cache_.size());
  for (const auto& [key, entry] : cache_) {
    retired_.push_back({entry.lease.receipt, entry.bytes});
  }
  lru_.clear();
  cache_.clear();
  reapRetired();
}

void ParsedArtifactCache::reapRetired() const {
  size_t index = 0;
  while (index < retired_.size()) {
    if (!retired_[index].receipt->released.load(std::memory_order_acquire)) {
      ++index;
      continue;
    }
    used_bytes_ -= retired_[index].bytes;
    if (index + 1 != retired_.size()) {
      retired_[index] = std::move(retired_.back());
    }
    retired_.pop_back();
  }
}

void ParsedArtifactCache::completeFailedLoad(
    const std::string& key,
    const std::shared_ptr<LoadState>& load) {
  load->complete = true;
  loads_.erase(key);
  load->ready.notify_all();
}

void ParsedArtifactCache::finishFailedLoad(
    const std::string& key,
    const std::shared_ptr<LoadState>& load,
    uint64_t reservation) {
  std::lock_guard<std::mutex> lock(mu_);
  if (reservation > reserved_bytes_) {
    throw std::logic_error("Parsed artifact reservation accounting underflow");
  }
  reserved_bytes_ -= reservation;
  completeFailedLoad(key, load);
}

}  // namespace pangrova::resource
