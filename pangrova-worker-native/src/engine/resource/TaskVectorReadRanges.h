// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <algorithm>
#include <cstddef>
#include <vector>

#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/TaskObjectReadBudget.h"

namespace pangrova::resource {

// A caller reserves the complete logical span, including gaps that the backend
// may coalesce over. Borrowed vector windows retain range order, destinations
// and gaps while bounding both the span and temporary descriptor count.
// Preserve a legitimate short result and never enter the next window if the
// backend did not complete the current one.
template <typename Range, typename Read, typename Checkpoint>
uint64_t readBoundedTaskVector(uint64_t offset, const std::vector<Range>& ranges,
    TaskObjectReadBudget::Attempt& attempt, Read&& read, Checkpoint&& checkpoint) {
  constexpr size_t kMaximumWindowRanges = 1024;
  std::vector<Range> window;
  window.reserve(std::min(ranges.size(), kMaximumWindowRanges));
  uint64_t span = 0;
  uint64_t returned = 0;
  auto flush = [&] {
    if (window.empty()) return true;
    checkpoint();
    attempt.startCall();
    const auto observed = read(offset, window);
    attempt.completeCall(observed);
    if (observed > span) throw std::runtime_error("Task backend returned an invalid vector length");
    checkpoint();
    returned = exactReadAdd(returned, observed);
    if (observed != span) return false;
    offset = exactReadAdd(offset, span);
    window.clear();
    span = 0;
    return true;
  };
  for (const auto& range : ranges) {
    for (size_t used = 0; used < range.size();) {
      const auto count = static_cast<size_t>(std::min<uint64_t>(
          range.size() - used, kExactReadRangeBytes - span));
      auto* data = range.data();
      window.emplace_back(data ? data + used : nullptr, count);
      span += count;
      used += count;
      if ((span == kExactReadRangeBytes || window.size() == kMaximumWindowRanges) && !flush()) {
        return returned;
      }
    }
  }
  (void)flush();
  return returned;
}

}  // namespace pangrova::resource
