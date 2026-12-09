#pragma once

#include <algorithm>
#include <optional>
#include <stdexcept>
#include "engine/merge/DeduplicateMergeReader.h"
#include "engine/merge/KeyVersionSelection.h"
#include "velox/vector/DecodedVector.h"

namespace pangrova::merge {

inline void validatePrimaryKey(const HeapEntry& entry,
    const std::vector<facebook::velox::column_index_t>& columns) {
  for (const auto column : columns) {
    facebook::velox::DecodedVector key(*entry.batch->childAt(column));
    if (key.isNullAt(entry.row)) throw std::invalid_argument("Paimon persisted primary key must not be null");
  }
}

inline int8_t persistedValueKind(const HeapEntry& entry) {
  const auto index = entry.batch->type()->asRow().getChildIdxIfExists("_VALUE_KIND");
  if (!index) return 0;
  facebook::velox::DecodedVector kinds(*entry.batch->childAt(*index));
  if (kinds.isNullAt(entry.row)) throw std::invalid_argument("Paimon value kind must not be null");
  const auto kind = kinds.valueAt<int8_t>(entry.row);
  if (kind < 0 || kind > 3) throw std::invalid_argument("Invalid Paimon persisted value kind");
  return kind;
}

// Consume every version, including later versions within the same reader, then
// apply the SDK merge semantics in persisted chronological sequence order.
template <typename Heap, typename Equal, typename Advance>
std::vector<HeapEntry> collectKeyVersions(Heap& heap, MergeStats& stats, Equal equal, Advance advance,
    const MergeCheckpoint& checkpoint) {
  std::vector<HeapEntry> versions;
  visitKeyVersions(heap, stats, equal, advance, persistedValueKind,
      [&](const auto& entry, int8_t) { versions.push_back(entry); }, checkpoint);
  std::stable_sort(versions.begin(), versions.end(), keyVersionBefore<HeapEntry>);
  checkpoint();
  return versions;
}

}  // namespace pangrova::merge
