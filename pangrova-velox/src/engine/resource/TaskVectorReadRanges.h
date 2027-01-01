// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <vector>

#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/TaskObjectReadBudget.h"

namespace pangrova::resource {

inline constexpr size_t kMaximumWindowRanges = 1024;
inline constexpr uint64_t kExactBorrowedScratchBytes = 64ULL * 1024;

// Regions carry independent offsets. Limit the borrowed descriptors for one
// owned read to the same bounds as the scatter scratch. A zero-length output,
// gap, overlap or reverse seek ends the run; the caller retains region order.
template <typename Regions>
size_t adjacentExactRegionEnd(const Regions& regions, size_t begin) {
  const auto& first = regions[begin];
  size_t end = begin + 1;
  uint64_t bytes = first.length;
  while (end < regions.size() && end - begin < kMaximumWindowRanges &&
      bytes > 0 && bytes < kExactBorrowedScratchBytes) {
    const auto& next = regions[end];
    if (!next.length || next.length > kExactBorrowedScratchBytes - bytes ||
        next.offset != exactReadAdd(first.offset, bytes)) break;
    bytes += next.length;
    ++end;
  }
  return end;
}

// A caller reserves the complete logical span, including gaps that the backend
// may coalesce over. Borrowed vector windows retain range order, destinations
// and gaps while bounding both the span and temporary descriptor count.
// Preserve a legitimate short result and never enter the next window if the
// backend did not complete the current one.
template <typename Range, typename Read, typename Checkpoint>
uint64_t readBoundedTaskVector(uint64_t offset, const std::vector<Range>& ranges,
    TaskObjectReadBudget::Attempt& attempt, Read&& read, Checkpoint&& checkpoint) {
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

// The exact object path charges only requested payload, not gaps between
// buffers. Coalesce adjacent small borrowed destinations into one joined
// provider range, then scatter from task-owned scratch. A single buffer or
// large range is still read directly; never fetch a skipped range or require
// scratch proportional to the requested object. The caller validates the
// complete vector and owns one byte/drain reservation across all reads.
template <typename Range, typename Read, typename AcquireScratch, typename Checkpoint>
void readBoundedExactBorrowedVector(uint64_t offset, const std::vector<Range>& ranges,
    Read&& read, AcquireScratch&& acquireScratch, Checkpoint&& checkpoint) {
  size_t groupFirst = 0;
  size_t groupEnd = 0;
  size_t groupCount = 0;
  uint64_t first = offset;
  uint64_t grouped = 0;
  // Retain only indexes into the existing caller-owned vector. Positive
  // slices are adjacent in object order and zero-length entries cost no I/O.
  auto flush = [&] {
    if (groupCount == 0) return;
    checkpoint();
    if (groupCount == 1) {
      read(first, grouped, ranges[groupFirst].data());
    } else {
      // Scratch is charged to the actual task pool for the complete joined
      // request and all ordered scatter copies; never retain it between groups.
      auto scratch = acquireScratch(grouped);
      if (!scratch) {
        // Coalescing is optional. If the task pool has no scratch headroom,
        // preserve the original direct-read behavior without reserving or
        // entering the provider twice.
        uint64_t start = first;
        for (size_t index = groupFirst; index < groupEnd; ++index) {
          const auto& slice = ranges[index];
          if (!slice.size()) continue;
          checkpoint();
          read(start, slice.size(), slice.data());
          start += slice.size();
        }
      } else {
        if (scratch->size() != grouped || !scratch->data()) {
          throw std::logic_error("Exact vector requires its complete task-owned scratch");
        }
        read(first, grouped, scratch->data());
        size_t copied = 0;
        for (size_t index = groupFirst; index < groupEnd; ++index) {
          const auto& slice = ranges[index];
          if (!slice.size()) continue;
          checkpoint();
          std::memcpy(slice.data(), scratch->data() + copied, slice.size());
          copied += slice.size();
        }
      }
    }
    checkpoint();
    groupCount = 0;
    grouped = 0;
  };
  for (size_t index = 0; index < ranges.size(); ++index) {
    checkpoint();
    const auto& range = ranges[index];
    const auto bytes = static_cast<uint64_t>(range.size());
    if (!bytes) continue;
    const auto next = exactReadAdd(offset, bytes);
    auto* destination = range.data();
    if (!destination) {
      flush();
    } else if (bytes > kExactBorrowedScratchBytes) {
      flush();
      forEachBoundedReadRange(offset, bytes, [&](uint64_t start, uint64_t count) {
        checkpoint();
        read(start, count, destination + (start - offset));
      });
    } else {
      if (bytes > kExactBorrowedScratchBytes - grouped || groupCount == kMaximumWindowRanges) {
        flush();
      }
      if (groupCount == 0) {
        first = offset;
        groupFirst = index;
      }
      groupEnd = index + 1;
      ++groupCount;
      grouped += bytes;
    }
    offset = next;
  }
  flush();
  checkpoint();
}

}  // namespace pangrova::resource
