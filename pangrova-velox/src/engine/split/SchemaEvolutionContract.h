#pragma once

#include "engine/split/SplitConfig.h"

#include <algorithm>
#include <cctype>
#include <stdexcept>
#include <string>
#include <unordered_set>

namespace pangrova::split {

// Field IDs are durable format identities, never physical column positions.
// A mapping identifies a target field only when an explicit mapping is present.
inline std::string normalizedPromotionName(std::string name) {
  std::transform(name.begin(), name.end(), name.begin(),
      [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
  return name;
}

inline void requireNamedTypePromotions(
    const std::vector<TypePromotionConfig>& promotions,
    const std::vector<ColumnMappingConfig>& mappings = {}) {
  std::unordered_set<int> ids;
  std::unordered_set<std::string> names;
  for (const auto& promotion : promotions) {
    const auto& name = promotion.column_name;
    if (promotion.field_id < 0 || name.empty() ||
        std::all_of(name.begin(), name.end(), [](unsigned char ch) { return std::isspace(ch); }) ||
        promotion.source_type.empty() || promotion.target_type.empty() ||
        !ids.insert(promotion.field_id).second ||
        !names.insert(normalizedPromotionName(name)).second) {
      throw std::invalid_argument("Type promotion requires a unique exact target field identity");
    }
    for (const auto& mapping : mappings) {
      const bool sameId = mapping.target_id == promotion.field_id;
      const bool sameName = normalizedPromotionName(mapping.target_name) == normalizedPromotionName(name);
      if (sameId != sameName ||
          (sameId && (mapping.target_name != name || mapping.source_id < 0))) {
        throw std::invalid_argument("Type promotion disagrees with the original target field mapping");
      }
    }
  }
}

}  // namespace pangrova::split
