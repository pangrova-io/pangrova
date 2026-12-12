// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <algorithm>
#include <cstddef>
#include <stdexcept>
#include <utility>

#include "engine/merge/ComplexAggregateBounds.h"
#include "engine/resource/OwnerMemoryResource.h"

namespace pangrova::merge {

// Keep immutable key and value references in the executing leaf owner.
// Materialize once after replaying the complete key history. The caller's
// exact element equality and ordering are unchanged; the key reference
// remains stable when its value is updated.
template <typename Element>
class OrderedMapAccumulator final {
 public:
  using Entry = std::pair<Element, Element>;
  explicit OrderedMapAccumulator(resource::OwnerMemoryResource& owner)
      : entries_(&owner) {}

  bool present() const { return present_; }
  const resource::OwnerVector<Entry>& entries() const { return entries_; }

  template <typename Get, typename Checkpoint>
  void resetRaw(bool present, size_t count, Get get, Checkpoint&& checkpoint) {
    requireInputBound(count);
    entries_.clear();
    present_ = present;
    if (!present) return;
    entries_.reserve(count);
    for (size_t i = 0; i < count; ++i) {
      if (i % 64 == 0) checkpoint();
      entries_.push_back(get(i));
    }
  }

  template <typename Get, typename Equal, typename Checkpoint>
  void update(bool sourcePresent, size_t count, bool retract,
      Get get, Equal equal, Checkpoint&& checkpoint) {
    requireInputBound(count);
    if (!sourcePresent || (retract && !present_)) return;
    if (!present_) {
      resetRaw(true, count, get, checkpoint);
      return;
    }
    for (size_t i = 0; i < count; ++i) {
      if (i % 64 == 0) checkpoint();
      auto entry = get(i);
      size_t inspected = 0;
      auto existing = std::find_if(entries_.begin(), entries_.end(), [&](const auto& value) {
        if (inspected++ % 64 == 0) checkpoint();
        return equal(value.first, entry.first);
      });
      if (retract) {
        if (existing != entries_.end()) entries_.erase(existing);
      } else if (existing != entries_.end()) {
        existing->second = std::move(entry.second);
      } else {
        if (entries_.size() == kMaxComplexAggregateElements) {
          throw std::runtime_error("Paimon merge_map exceeds 65536 elements");
        }
        entries_.push_back(std::move(entry));
      }
    }
  }

  void release() {
    resource::OwnerVector<Entry> empty(entries_.get_allocator());
    entries_.swap(empty);
    present_ = false;
  }

 private:
  static void requireInputBound(size_t count) {
    if (count > kMaxComplexAggregateElements) {
      throw std::runtime_error("Paimon merge_map input exceeds 65536 elements");
    }
  }

  resource::OwnerVector<Entry> entries_;
  bool present_{false};
};

}  // namespace pangrova::merge
