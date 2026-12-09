// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cstddef>
#include <optional>
#include <stdexcept>

#include "engine/merge/MergeCheckpoint.h"

namespace pangrova::merge {

// The persisted chronology is the same for both ordered aggregate replay
// and the streaming first/latest selection. An exact tie retains pop order,
// as the existing stable sort does.
template <typename Version>
bool keyVersionBefore(const Version& first, const Version& second) {
  if (first.sequence_num != second.sequence_num) {
    return first.sequence_num < second.sequence_num;
  }
  return first.reader_index < second.reader_index;
}

template <typename Version>
bool retainLatestKeyVersion(std::optional<Version>& winner, const Version& candidate) {
  if (winner && keyVersionBefore(candidate, *winner)) return false;
  winner = candidate; // Later pop wins an exact chronological tie.
  return true;
}

template <typename Version>
void retainFirstKeyVersion(std::optional<Version>& winner, const Version& candidate) {
  if (!winner || keyVersionBefore(candidate, *winner)) winner = candidate;
}

// Consume all admitted versions in their existing heap/reader order. The
// visitor can keep a single winner or materialize a chronological group for
// engines which genuinely need every historical value. Neither the existing
// version bound, kind validation nor the merge counters depends on that choice.
template <typename Heap, typename Stats, typename Equal, typename Advance, typename Kind, typename Visit>
void visitKeyVersions(Heap& heap, Stats& stats, Equal equal, Advance advance, Kind kind, Visit visit,
    const MergeCheckpoint& checkpoint = [] {}) {
  const auto key = heap.top();
  size_t count = 0;
  do {
    mergeCheckpointAt(count, checkpoint);
    if (count == 65536) throw std::runtime_error("Native MOR exceeds 65536 versions for one primary key");
    auto entry = heap.top();
    heap.pop();
    const auto valueKind = kind(entry);
    visit(entry, valueKind);
    ++count;
    ++stats.input_rows;
    advance(entry);
  } while (!heap.empty() && equal(key, heap.top()));
  stats.merged_rows += count - 1;
  checkpoint();
}

}  // namespace pangrova::merge
