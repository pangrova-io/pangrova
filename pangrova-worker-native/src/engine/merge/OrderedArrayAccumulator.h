// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <algorithm>
#include <cstddef>
#include <stdexcept>
#include <utility>

#include "engine/resource/OwnerMemoryResource.h"

namespace pangrova::merge {

inline constexpr size_t kMaxComplexAggregateElements = 65536;

// Store the chronological element references under the executing owner.
// The caller materializes a single final array while the referenced source
// batches are still alive. COLLECT removes one matching occurrence; the
// SDK's unkeyed NESTED_UPDATE removes all equal non-NULL rows.
template <typename Element>
class OrderedArrayAccumulator final {
 public:
  explicit OrderedArrayAccumulator(resource::OwnerMemoryResource& owner)
      : entries_(&owner) {}

  bool present() const { return present_; }
  const resource::OwnerVector<Element>& entries() const { return entries_; }

  template <typename Get, typename Checkpoint>
  void resetRaw(bool present, size_t count, Get get, Checkpoint&& checkpoint) {
    requireInputBound(count);
    entries_.clear();
    present_ = present;
    rawSeed_ = present;
    if (!present) return;
    entries_.reserve(count);
    for (size_t i = 0; i < count; ++i) {
      if (i % 64 == 0) checkpoint();
      entries_.push_back(get(i));
    }
  }

  template <typename Get, typename IsNull, typename Equal, typename Checkpoint>
  void update(bool sourcePresent, size_t count, bool retract, bool nested,
      Get get, IsNull isNull, Equal equal, Checkpoint&& checkpoint) {
    requireInputBound(count);
    if (!sourcePresent || (retract && !present_)) return;
    if (nested && present_ && rawSeed_) {
      // A raw DELETE seed preserves literal NULL rows until the first
      // non-NULL aggregate array is applied.
      size_t inspected = 0;
      entries_.erase(std::remove_if(entries_.begin(), entries_.end(), [&](const auto& element) {
        if (inspected++ % 64 == 0) checkpoint();
        return isNull(element);
      }), entries_.end());
    }
    present_ = true;
    rawSeed_ = false;
    for (size_t i = 0; i < count; ++i) {
      if (i % 64 == 0) checkpoint();
      auto element = get(i);
      if (nested && isNull(element)) continue;
      if (retract) {
        size_t inspected = 0;
        const auto matches = [&](const auto& existing) {
          if (inspected++ % 64 == 0) checkpoint();
          return equal(existing, element);
        };
        if (nested) {
          entries_.erase(std::remove_if(entries_.begin(), entries_.end(), matches), entries_.end());
        } else if (auto found = std::find_if(entries_.begin(), entries_.end(), matches); found != entries_.end()) {
          entries_.erase(found);
        }
      } else {
        if (entries_.size() == kMaxComplexAggregateElements) throw std::runtime_error("Paimon array aggregate exceeds 65536 elements");
        entries_.push_back(std::move(element));
      }
    }
  }

  void release() {
    resource::OwnerVector<Element> empty(entries_.get_allocator());
    entries_.swap(empty);
    present_ = false;
    rawSeed_ = false;
  }

 private:
  static void requireInputBound(size_t count) {
    if (count > kMaxComplexAggregateElements) throw std::runtime_error("Paimon array aggregate input exceeds 65536 elements");
  }

  resource::OwnerVector<Element> entries_;
  bool present_{false};
  bool rawSeed_{false};
};

}  // namespace pangrova::merge
