// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "capabilities/artifact/ArtifactCacheBookkeeping.h"

#include <iterator>
#include <stdexcept>

namespace pangrova::artifact {
namespace {
std::pmr::memory_resource* requireMetadata(std::pmr::memory_resource* metadata) {
  if (!metadata) throw std::invalid_argument("Artifact cache requires a metadata allocator");
  return metadata;
}
}  // namespace

ArtifactCacheBookkeeping::ArtifactCacheBookkeeping(std::pmr::memory_resource* metadata)
    : metadata_(requireMetadata(metadata)), entries_(metadata_), loads_(metadata_), lru_(metadata_) {}

void ArtifactCacheBookkeeping::reset(uint64_t capacity) {
  if (!loads_.empty()) throw std::logic_error("Cannot reset artifact cache during a load");
  for (const auto& [key, entry] : entries_) {
    (void)key;
    if (entry.use_count() != 1) throw std::logic_error("Cannot reset artifact cache with pinned objects");
  }
  entries_.clear();
  lru_.clear();
  capacity_ = capacity;
  used_ = 0;
  reserved_ = 0;
}

bool ArtifactCacheBookkeeping::fits(uint64_t bytes) const noexcept {
  return used_ <= capacity_ && reserved_ <= capacity_ - used_ &&
      bytes <= capacity_ - used_ - reserved_;
}

void ArtifactCacheBookkeeping::insert(const EntryPtr& entry, bool front) {
  const auto [position, inserted] = entries_.emplace(entry->key, entry);
  if (!inserted) throw std::logic_error("Duplicate artifact cache entry");
  try {
    if (front) {
      lru_.push_front(entry->key);
      entry->lru = lru_.begin();
    } else {
      lru_.push_back(entry->key);
      entry->lru = std::prev(lru_.end());
    }
  } catch (...) {
    entries_.erase(position);
    throw;
  }
}

void ArtifactCacheBookkeeping::erase(const Entries::iterator& entry) {
  lru_.erase(entry->second->lru);
  entries_.erase(entry);
}

void ArtifactCacheBookkeeping::addWarm(const EntryPtr& entry) {
  if (!entry || entry->key.empty() || entry->path.empty() || entry->size == 0 || entry->verified ||
      !fits(entry->size)) {
    throw std::invalid_argument("Invalid warm artifact cache entry");
  }
  insert(entry, false);
  used_ += entry->size;
}

void ArtifactCacheBookkeeping::touch(const EntryPtr& entry) {
  lru_.splice(lru_.begin(), lru_, entry->lru);
}

void ArtifactCacheBookkeeping::retire(const std::string& key) {
  const auto position = entries_.find(key);
  if (position == entries_.end() || position->second.use_count() != 1 || loads_.contains(key) ||
      !position->second->pendingCleanup.empty() ||
      position->second->size > used_) {
    throw std::logic_error("Cannot retire an unowned or pinned artifact cache entry");
  }
  used_ -= position->second->size;
  erase(position);
}

ArtifactCacheBookkeeping::LoadPtr ArtifactCacheBookkeeping::beginLoad(const EntryPtr& entry, bool warm) {
  if (!entry || entry->key.empty() || entry->path.empty() || entry->size == 0 || entry->verified ||
      !entry->pendingCleanup.empty() || loads_.contains(entry->key)) {
    throw std::invalid_argument("Invalid artifact cache load owner");
  }
  const auto existing = entries_.find(entry->key);
  if (warm) {
    if (existing == entries_.end() || existing->second != entry || entry->size > used_) {
      throw std::logic_error("Warm artifact cache load differs from its resident owner");
    }
  } else if (existing != entries_.end() || !fits(entry->size)) {
    throw std::runtime_error("Artifact cache has no exact available load reservation");
  }

  auto load = std::allocate_shared<LoadState>(
      std::pmr::polymorphic_allocator<LoadState>(metadata_), entry, warm);
  const auto [position, inserted] = loads_.emplace(entry->key, load);
  if (!inserted) throw std::logic_error("Duplicate artifact cache load");
  if (!warm) {
    try {
      insert(entry, true);
    } catch (...) {
      loads_.erase(position);
      throw;
    }
    reserved_ += entry->size;
  }
  return load;
}

ArtifactCacheBookkeeping::Loads::iterator ArtifactCacheBookkeeping::requireLoad(const LoadPtr& load) {
  if (!load || !load->entry || load->complete) throw std::logic_error("Artifact cache load already completed");
  const auto position = loads_.find(load->entry->key);
  const auto entry = entries_.find(load->entry->key);
  if (position == loads_.end() || position->second != load || entry == entries_.end() ||
      entry->second != load->entry || load->entry->verified ||
      (load->warm ? load->entry->size > used_ : load->entry->size > reserved_)) {
    throw std::logic_error("Artifact cache load lost its accounted owner");
  }
  return position;
}

void ArtifactCacheBookkeeping::complete(const Loads::iterator& position, const LoadPtr& load) {
  load->complete = true;
  loads_.erase(position);
  load->ready.notify_all();
}

void ArtifactCacheBookkeeping::publish(const LoadPtr& load) {
  const auto position = requireLoad(load);
  if (!load->entry->pendingCleanup.empty()) throw std::logic_error("Artifact cache cleanup is not confirmed");
  if (!load->warm) {
    reserved_ -= load->entry->size;
    used_ += load->entry->size;
  }
  load->entry->verified = true;
  touch(load->entry);
  complete(position, load);
}

void ArtifactCacheBookkeeping::fail(const LoadPtr& load, std::exception_ptr failure, bool keepLocal) {
  const auto position = requireLoad(load);
  if (!failure) throw std::invalid_argument("Artifact cache load failure requires its original error");
  const bool retained = keepLocal || !load->entry->pendingCleanup.empty();
  if (!load->warm) {
    reserved_ -= load->entry->size;
    if (retained) used_ += load->entry->size;
    else erase(entries_.find(load->entry->key));
  } else if (!retained) {
    // The existing warm owner is released only when its local absence is
    // actually confirmed, never just because verification did not succeed.
    used_ -= load->entry->size;
    erase(entries_.find(load->entry->key));
  }
  load->failure = std::move(failure);
  complete(position, load);
}

}  // namespace pangrova::artifact
