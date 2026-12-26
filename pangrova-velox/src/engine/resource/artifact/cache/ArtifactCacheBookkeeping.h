// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <condition_variable>
#include <cstdint>
#include <exception>
#include <list>
#include <memory>
#include <memory_resource>
#include <string>
#include <unordered_map>
#include <utility>

namespace pangrova::resource {

// Metadata and byte accounting share the enclosing cache's state lock.
// A new load registers every potentially allocating index node before it
// reserves bytes or enters storage I/O; publication only changes ownership.
class ArtifactCacheBookkeeping final {
 public:
  using Lru = std::pmr::list<std::string>;
  struct Entry {
    Entry(std::string cacheKey, std::string localPath, uint64_t bytes, std::string tenantKey)
        : key(std::move(cacheKey)), path(std::move(localPath)), size(bytes), tenant(std::move(tenantKey)) {}
    const std::string key;
    const std::string path;
    const uint64_t size;
    const std::string tenant;
    std::string pendingCleanup;
    bool verified = false;
    Lru::iterator lru;
  };
  using EntryPtr = std::shared_ptr<Entry>;
  struct LoadState {
    LoadState(EntryPtr supplied, bool existing) : entry(std::move(supplied)), warm(existing) {}
    const EntryPtr entry;
    const bool warm;
    bool complete = false;
    std::exception_ptr failure;
    std::condition_variable ready;
  };
  using LoadPtr = std::shared_ptr<LoadState>;
  using Entries = std::pmr::unordered_map<std::string, EntryPtr>;
  using Loads = std::pmr::unordered_map<std::string, LoadPtr>;

  // The metadata allocator outlives this book and its coalesced load owners.
  explicit ArtifactCacheBookkeeping(std::pmr::memory_resource* metadata = std::pmr::get_default_resource());
  ArtifactCacheBookkeeping(const ArtifactCacheBookkeeping&) = delete;
  ArtifactCacheBookkeeping& operator=(const ArtifactCacheBookkeeping&) = delete;

  void reset(uint64_t capacity, uint64_t tenantLimit = 0);
  uint64_t tenantLimit() const noexcept { return tenantLimit_; }
  bool fitsTenant(const std::string& tenant, uint64_t bytes) const noexcept;
  uint64_t capacity() const noexcept { return capacity_; }
  uint64_t used() const noexcept { return used_; }
  uint64_t reserved() const noexcept { return reserved_; }
  bool fits(uint64_t bytes) const noexcept;
  const Entries& entries() const noexcept { return entries_; }
  const Loads& loads() const noexcept { return loads_; }
  const Lru& lru() const noexcept { return lru_; }

  void addWarm(const EntryPtr& entry);
  void touch(const EntryPtr& entry);
  // The cache has already proved local removal/absence; never retire a pin.
  void retire(const std::string& key);
  LoadPtr beginLoad(const EntryPtr& entry, bool warm);
  // No allocations after actual local/provider I/O has finished.
  void publish(const LoadPtr& load);
  // Unconfirmed local files remain accounted and unverified for later reuse
  // or cache-owned cleanup. Existing warm credit is never double-reserved.
  void fail(const LoadPtr& load, std::exception_ptr failure, bool keepLocal);

 private:
  void insert(const EntryPtr& entry, bool front);
  void erase(const Entries::iterator& entry);
  Loads::iterator requireLoad(const LoadPtr& load);
  void complete(const Loads::iterator& position, const LoadPtr& load);

  std::pmr::memory_resource* const metadata_;
  uint64_t capacity_ = 0;
  uint64_t tenantLimit_ = 0;
  // An entry is charged from registration through retirement. Publication
  // moves the global reservation to used bytes without a second tenant charge.
  std::pmr::unordered_map<std::string, uint64_t> tenantBytes_;
  uint64_t used_ = 0;
  uint64_t reserved_ = 0;
  Entries entries_;
  Loads loads_;
  Lru lru_;
};

}  // namespace pangrova::resource
