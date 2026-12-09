#pragma once

#include <algorithm>
#include <optional>
#include <stdexcept>
#include "engine/columnar/JavaFloatingOrder.h"
#include "engine/merge/DeduplicateMergeReader.h"
#include "engine/merge/KeyVersionSelection.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/SimpleVector.h"

namespace pangrova::merge {

inline void validatePrimaryKey(const HeapEntry& entry,
    const std::vector<facebook::velox::column_index_t>& columns) {
  for (const auto column : columns) {
    facebook::velox::DecodedVector key(*entry.batch->childAt(column));
    if (key.isNullAt(entry.row)) throw std::invalid_argument("Paimon persisted primary key must not be null");
  }
}

// Persisted Paimon primary keys use the SDK's Java FLOAT/DOUBLE order,
// unlike SQL value equality which treats -0 and +0 as equal. Apply the same
// comparison both when ordering the heap and determining a version group.
// Leave other scalar types and the existing null comparison/validation alone.
template <typename T>
std::optional<int32_t> compareFloatingKey(const HeapEntry& a, const HeapEntry& b,
    facebook::velox::column_index_t column) {
  using facebook::velox::SimpleVector;
  const auto* left = a.batch->childAt(column)->loadedVector();
  const auto* right = b.batch->childAt(column)->loadedVector();
  if (left->isNullAt(a.row) || right->isNullAt(b.row)) return std::nullopt;
  const auto* leftValues = left->as<SimpleVector<T>>();
  const auto* rightValues = right->as<SimpleVector<T>>();
  if (!leftValues || !rightValues) return std::nullopt;
  return columnar::compareJavaFloating(leftValues->valueAt(a.row), rightValues->valueAt(b.row));
}

inline int32_t comparePersistedPrimaryKeys(const HeapEntry& a, const HeapEntry& b,
    const std::vector<facebook::velox::column_index_t>& columns) {
  using namespace facebook::velox;
  CompareFlags flags;
  flags.nullsFirst = false;
  flags.ascending = true;
  for (const auto column : columns) {
    const auto& left = a.batch->childAt(column);
    const auto& right = b.batch->childAt(column);
    std::optional<int32_t> comparison;
    if (left->typeKind() == TypeKind::REAL && right->typeKind() == TypeKind::REAL &&
        left->type()->equivalent(*REAL()) && right->type()->equivalent(*REAL())) {
      comparison = compareFloatingKey<float>(a, b, column);
    } else if (left->typeKind() == TypeKind::DOUBLE && right->typeKind() == TypeKind::DOUBLE &&
        left->type()->equivalent(*DOUBLE()) && right->type()->equivalent(*DOUBLE())) {
      comparison = compareFloatingKey<double>(a, b, column);
    }
    if (!comparison) comparison = left->compare(right.get(), a.row, b.row, flags);
    if (comparison && *comparison != 0) return *comparison;
  }
  return 0;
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
