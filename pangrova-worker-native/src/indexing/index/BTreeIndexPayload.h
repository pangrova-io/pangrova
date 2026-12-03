#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "indexing/index/BTreeIndexReader.h"

namespace pangrova::index::btree {

using CompositeComponent = std::variant<std::u16string, int32_t, int64_t>;

struct CompositeKey {
  std::vector<CompositeComponent> components;
};

using Key = std::variant<std::u16string, int32_t, int64_t, double, float, bool,
                         CompositeKey, std::monostate>;

enum class PredicateKind {
  kEqual,
  kRange,
  kInList,
  kIsNull,
  kIsNotNull,
};

struct Predicate {
  PredicateKind kind;
  std::vector<Key> values;
  std::optional<Key> lower;
  std::optional<Key> upper;
  bool lowerInclusive = false;
  bool upperInclusive = false;
};

/// Pure value and payload contracts shared with the protocol adapter.
std::u16string readUtf8(std::string_view bytes);
std::optional<CompositeComponent> compositeComponent(const Key& key);
bool sameKeyType(const Key& left, const Key& right);
BTreeIndexReader::Result evaluatePayload(const std::string& payload, const Predicate& predicate);

}  // namespace pangrova::index::btree
